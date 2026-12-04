// Package dynamo persists invoices in one DynamoDB table through aws/durable
// and aws/table. Durable owns the aggregate rows (PK=TENANT#<t>#INVOICE#<i>,
// SK=state|outbox#…|inbox#…); the application owns listing, totals, registry
// and signal rows. See docs/data-model.md.
package dynamo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/durable"
	"github.com/skolldire/go-engine/aws/table"
	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/invoice-intake/internal/adapter/event"
	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

// Shards spreads registry and signal rows over several partitions.
const Shards = 8

// GSI1 is the month-partitioned listing index.
var GSI1 = table.Index{Name: "gsi1", PartitionKey: "GSI1PK", SortKey: "GSI1SK"}

// ListingItem is the listing row: PK=TENANT#<t>, SK=INVOICE#<i>, with the GSI1
// keys TENANT#<t>#MONTH#<yyyy-mm> and <date>#<id>.
type ListingItem struct {
	PK     string `dynamo:"pk"`
	SK     string `dynamo:"sk"`
	GSI1PK string
	GSI1SK string
	Body   []byte
}

// Store implements the persistence ports on DynamoDB.
type Store struct {
	records *table.Client[durable.Record]
	views   *table.Client[ListingItem]
	durable *durable.Client
}

// New wires the store over two typed clients of the same table.
func New(records *table.Client[durable.Record], views *table.Client[ListingItem]) (*Store, error) {
	d, err := durable.New(records)
	if err != nil {
		return nil, err
	}
	return &Store{records, views, d}, nil
}

// Reserve needs a durable operation that creates the initial state without an
// event and with extra rows (idempotency, registry) in the same transaction.
// TODO(go-engine durable.Create): implement with the published API; until then
// the memory adapter implements port.InvoiceReservations.
func (s *Store) Reserve(context.Context, invoice.Invoice, port.Idempotency) (invoice.Invoice, bool, error) {
	return invoice.Invoice{}, false, fmt.Errorf("%w: durable.Create", port.ErrAwaitingEngine)
}

// Load reads the authoritative state with a consistent read.
func (s *Store) Load(ctx context.Context, t invoice.TenantID, id invoice.ID) (invoice.Invoice, int64, error) {
	return s.load(ctx, event.Aggregate(t, id))
}

func (s *Store) load(ctx context.Context, agg string) (invoice.Invoice, int64, error) {
	body, version, err := s.durable.State(ctx, agg)
	if errors.Is(err, core.ErrNotFound) {
		return invoice.Invoice{}, 0, port.ErrNotFound
	}
	if err != nil {
		return invoice.Invoice{}, 0, err
	}
	var inv invoice.Invoice
	return inv, version, json.Unmarshal(body, &inv)
}

// StageQueued commits the queued state and its outbox event with durable.Stage.
// TODO(go-engine extra rows in Stage): write rows.Listing and rows.Signal in the
// same transaction. Rows are refused rather than written after the commit.
func (s *Store) StageQueued(ctx context.Context, inv invoice.Invoice, expected int64, headers map[string]string, rows port.TxRows) error {
	if rows != (port.TxRows{}) {
		return fmt.Errorf("%w: extra rows in durable.Stage", port.ErrAwaitingEngine)
	}
	ev, err := event.Queued(inv, headers)
	if err != nil {
		return err
	}
	body, err := json.Marshal(inv)
	if err != nil {
		return err
	}
	// The token covers the whole transaction: an identical retry after an unknown
	// outcome is idempotent, while a concurrent confirmation with other headers
	// gets its own token and fails its version condition instead of a token mismatch.
	evJSON, _ := json.Marshal(ev)
	sum := sha256.Sum256(fmt.Appendf(nil, "%d|%s|%s", expected, body, evJSON))
	return mapErr(s.durable.Stage(ctx, ev.Key, body, expected, ev, hex.EncodeToString(sum[:16])))
}

// ApplyOnce commits the state and the inbox marker with durable.ApplyOnce.
// TODO(go-engine extra rows in ApplyOnce): write the listing row and the monthly
// totals in the same transaction, protected by the inbox.
func (s *Store) ApplyOnce(ctx context.Context, inv invoice.Invoice, expected int64, consumer, eventID string, payload []byte, rows port.TxRows) (bool, error) {
	if rows != (port.TxRows{}) {
		return false, fmt.Errorf("%w: extra rows in durable.ApplyOnce", port.ErrAwaitingEngine)
	}
	body, err := json.Marshal(inv)
	if err != nil {
		return false, err
	}
	applied, err := s.durable.ApplyOnce(ctx, event.Aggregate(inv.TenantID, inv.ID), consumer, eventID, payload, body, expected)
	return applied, mapErr(err)
}

func mapErr(err error) error {
	switch {
	case errors.Is(err, durable.ErrEventConflict):
		return fmt.Errorf("%w: %w", port.ErrEventConflict, err)
	case errors.Is(err, table.ErrConditionFailed):
		return fmt.Errorf("%w: %w", port.ErrVersionConflict, err)
	}
	return err
}

// Page reads one page of a month partition through GSI1, newest first.
func (s *Store) Page(ctx context.Context, t invoice.TenantID, month invoice.Month, cursor string, size int) ([]port.ListingRow, string, error) {
	page, err := s.views.QueryPage(ctx, "TENANT#"+string(t)+"#MONTH#"+string(month), table.PageOptions{Index: &GSI1, Cursor: cursor, QueryOptions: table.QueryOptions{Descending: true, PageSize: size}})
	if err != nil {
		if errors.Is(err, core.ErrInvalidInput) {
			return nil, "", port.ErrInvalidCursor
		}
		return nil, "", err
	}
	rows := make([]port.ListingRow, 0, len(page.Items))
	for _, item := range page.Items {
		var s invoice.Summary
		if err := json.Unmarshal(item.Body, &s); err != nil {
			return nil, "", err
		}
		rows = append(rows, port.ListingRow{Month: month, Sort: item.GSI1SK, Summary: s})
	}
	return rows, page.Next, nil
}

// MonthlyTotals reads the rows PK=TENANT#<t>, SK=TOTALS#<month>#<bucket>.
func (s *Store) MonthlyTotals(ctx context.Context, t invoice.TenantID, month invoice.Month) ([]invoice.MonthlyDelta, error) {
	var out []invoice.MonthlyDelta
	for row, err := range s.records.Query(ctx, "TENANT#"+string(t), table.QueryOptions{SortPrefix: "TOTALS#" + string(month) + "#", PageSize: 100}) {
		if err != nil {
			return nil, err
		}
		var d invoice.MonthlyDelta
		if err := json.Unmarshal(row.Body, &d); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, nil
}

func shard(agg string) string {
	h := fnv.New32a()
	h.Write([]byte(agg))
	return fmt.Sprint(h.Sum32() % Shards)
}

// Signals pages through DISPATCH#<shard> rows across all shards.
func (s *Store) Signals(ctx context.Context, cursor string, limit int) ([]string, string, error) {
	return s.scan(ctx, "DISPATCH#", cursor, limit)
}

// Registered pages through REGISTRY#<shard> rows across all shards.
func (s *Store) Registered(ctx context.Context, cursor string, limit int) ([]string, string, error) {
	return s.scan(ctx, "REGISTRY#", cursor, limit)
}

type shardCursor struct {
	Shard int    `json:"s"`
	Inner string `json:"c,omitempty"`
}

func (s *Store) scan(ctx context.Context, prefix, raw string, limit int) ([]string, string, error) {
	var c shardCursor
	if raw != "" && json.Unmarshal([]byte(raw), &c) != nil {
		return nil, "", port.ErrInvalidCursor
	}
	page, err := s.records.QueryPage(ctx, fmt.Sprint(prefix, c.Shard), table.PageOptions{Cursor: c.Inner, QueryOptions: table.QueryOptions{PageSize: limit}})
	if err != nil {
		return nil, "", err
	}
	aggs := make([]string, 0, len(page.Items))
	for _, row := range page.Items {
		aggs = append(aggs, row.SK)
	}
	switch {
	case page.Next != "":
		c.Inner = page.Next
	case c.Shard+1 < Shards:
		c = shardCursor{Shard: c.Shard + 1}
	default:
		return aggs, "", nil
	}
	next, _ := json.Marshal(c)
	return aggs, string(next), nil
}

// ClearSignal deletes a dispatch signal.
func (s *Store) ClearSignal(ctx context.Context, agg string) error {
	return s.records.Delete(ctx, table.Key{PK: "DISPATCH#" + shard(agg), SK: agg})
}

// Dispatch drains one aggregate's outbox with durable.DispatchPage.
func (s *Store) Dispatch(ctx context.Context, agg string, publisher outbox.Publisher) error {
	cursor := ""
	for {
		next, err := s.durable.DispatchPage(ctx, agg, cursor, 25, publisher)
		if err != nil || next == "" {
			return err
		}
		cursor = next
	}
}

// Status returns an aggregate's status and reservation time.
func (s *Store) Status(ctx context.Context, agg string) (invoice.Status, time.Time, error) {
	inv, _, err := s.load(ctx, agg)
	return inv.Status, inv.CreatedAt, err
}

// Retire deletes a registry row. Callers retire only terminal or abandoned
// invoices after draining their outbox.
func (s *Store) Retire(ctx context.Context, agg string) error {
	return s.records.Delete(ctx, table.Key{PK: "REGISTRY#" + shard(agg), SK: agg})
}

// Ping reads a key that never exists; a not-found answer proves the table is reachable.
func (s *Store) Ping(ctx context.Context) error {
	_, err := s.records.Get(ctx, table.Key{PK: "HEALTH", SK: "HEALTH"})
	if errors.Is(err, core.ErrNotFound) {
		return nil
	}
	return err
}
