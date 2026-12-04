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

const Shards = 8

var GSI1 = table.Index{Name: "gsi1", PartitionKey: "GSI1PK", SortKey: "GSI1SK"}

type ListingItem struct {
	PK     string `dynamo:"pk"`
	SK     string `dynamo:"sk"`
	GSI1PK string
	GSI1SK string
	Body   []byte
}

type Store struct {
	records *table.Client[durable.Record]
	views   *table.Client[ListingItem]
	durable *durable.Client
}

func New(records *table.Client[durable.Record], views *table.Client[ListingItem]) (*Store, error) {
	d, err := durable.New(records)
	if err != nil {
		return nil, err
	}
	return &Store{records, views, d}, nil
}

// TODO(go-engine durable.Create): reserve state, idempotency and registry in one transaction.
func (s *Store) Reserve(context.Context, invoice.Invoice, port.Idempotency) (invoice.Invoice, bool, error) {
	return invoice.Invoice{}, false, fmt.Errorf("%w: durable.Create", port.ErrAwaitingEngine)
}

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

// TODO(go-engine extra rows in Stage): write rows.Listing and rows.Signal in the Stage transaction.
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
	return mapErr(s.durable.Stage(ctx, ev.Key, body, expected, ev, tokenForIdenticalRetry(expected, body, ev)))
}

// TODO(go-engine extra rows in ApplyOnce): write rows.Listing and rows.Monthly in the ApplyOnce transaction.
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

func tokenForIdenticalRetry(expected int64, state []byte, ev outbox.Event) string {
	evJSON, _ := json.Marshal(ev)
	sum := sha256.Sum256(fmt.Appendf(nil, "%d|%s|%s", expected, state, evJSON))
	return hex.EncodeToString(sum[:16])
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

func (s *Store) Signals(ctx context.Context, cursor string, limit int) ([]string, string, error) {
	return s.scan(ctx, "DISPATCH#", cursor, limit)
}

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

func (s *Store) ClearSignal(ctx context.Context, agg string) error {
	return s.records.Delete(ctx, table.Key{PK: "DISPATCH#" + shard(agg), SK: agg})
}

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

func (s *Store) Status(ctx context.Context, agg string) (invoice.Status, time.Time, error) {
	inv, _, err := s.load(ctx, agg)
	return inv.Status, inv.CreatedAt, err
}

func (s *Store) Retire(ctx context.Context, agg string) error {
	return s.records.Delete(ctx, table.Key{PK: "REGISTRY#" + shard(agg), SK: agg})
}

func (s *Store) Ping(ctx context.Context) error {
	_, err := s.records.Get(ctx, table.Key{PK: "HEALTH", SK: "HEALTH"})
	if errors.Is(err, core.ErrNotFound) {
		return nil
	}
	return err
}
