package dynamo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"iter"

	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/durable"
	"github.com/skolldire/go-engine/aws/table"
	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/invoice-intake/invoice-api/internal/adapter/event"
	"github.com/skolldire/invoice-intake/invoice-api/internal/application/port"
	"github.com/skolldire/invoice-intake/invoice-api/internal/domain/document"
)

const Shards = 8

var GSI1 = table.Index{Name: "gsi1", PartitionKey: "GSI1PK", SortKey: "GSI1SK"}

type ListingItem struct {
	PK     string `dynamo:"pk"`
	SK     string `dynamo:"sk"`
	GSI1PK string
	GSI1SK string
	Body   []byte
	Count  int64
	Minor  int64
}

type projectionTable interface {
	Query(context.Context, any, table.QueryOptions) iter.Seq2[ListingItem, error]
	QueryPageWithSort(context.Context, any, table.PageOptions, table.SortCondition) (table.Page[ListingItem], error)
}

type Store struct {
	records durable.Store
	views   projectionTable
	durable *durable.Client
}

func New(records durable.Store, views projectionTable) (*Store, error) {
	d, err := durable.New(records)
	if err != nil {
		return nil, err
	}
	return &Store{records, views, d}, nil
}

func (s *Store) Reserve(ctx context.Context, inv document.ExpenseDocument, idem port.Idempotency) (document.ExpenseDocument, bool, error) {
	body, err := json.Marshal(inv)
	if err != nil {
		return document.ExpenseDocument{}, false, err
	}
	agg := event.Aggregate(inv.TenantID, inv.ID)
	key := table.Key{PK: tenantKey(inv.TenantID), SK: "IDEMPOTENCY#" + idem.KeyHash}
	_, err = s.durable.Create(ctx, agg, body, durable.WriteOptions{Additional: []table.Action{
		{Key: key, Put: map[string]any{"Body": []byte(agg), "Fingerprint": []byte(idem.RequestHash)}, Condition: table.Condition{Attribute: "PK", Absent: true}},
		{Key: locatorKey("REGISTRY#", agg), Put: map[string]any{"Version": int64(1)}},
	}})
	if err == nil {
		return inv, false, nil
	}
	var writeErr *durable.WriteError
	if !errors.As(err, &writeErr) && !errors.Is(err, durable.ErrCreateConflict) {
		return document.ExpenseDocument{}, false, err
	}
	row, readErr := s.records.Get(ctx, key)
	if readErr != nil {
		return document.ExpenseDocument{}, false, errors.Join(mapErr(err), readErr)
	}
	if string(row.Fingerprint) != idem.RequestHash {
		return document.ExpenseDocument{}, false, port.ErrIdempotencyConflict
	}
	stored, _, err := s.load(ctx, string(row.Body))
	return stored, true, err
}

func tenantKey(tenant document.TenantID) string { return "TENANT#" + string(tenant) }

func locatorKey(prefix, aggregate string) table.Key {
	return table.Key{PK: prefix + shard(aggregate), SK: aggregate}
}

func (s *Store) Load(ctx context.Context, t document.TenantID, id document.ID) (document.ExpenseDocument, int64, error) {
	return s.load(ctx, event.Aggregate(t, id))
}

func (s *Store) load(ctx context.Context, agg string) (document.ExpenseDocument, int64, error) {
	body, version, err := s.durable.State(ctx, agg)
	if errors.Is(err, core.ErrNotFound) {
		return document.ExpenseDocument{}, 0, port.ErrNotFound
	}
	if err != nil {
		return document.ExpenseDocument{}, 0, err
	}
	var inv document.ExpenseDocument
	err = json.Unmarshal(body, &inv)
	return inv, version, err
}

func (s *Store) StageQueued(ctx context.Context, inv document.ExpenseDocument, expected int64, headers map[string]string, rows port.TxRows) error {
	if rows.Monthly != nil {
		return errors.New("dynamo: monthly totals change only with ApplyOnce")
	}
	ev, err := event.Queued(inv, headers)
	if err != nil {
		return err
	}
	body, err := json.Marshal(inv)
	if err != nil {
		return err
	}
	actions, err := projectionActions(inv.TenantID, rows)
	if err != nil {
		return err
	}
	if rows.Signal {
		actions = append(actions,
			table.Action{Key: locatorKey("REGISTRY#", ev.Key), Put: map[string]any{"Version": int64(2)}},
			table.Action{Key: locatorKey("DISPATCH#", ev.Key), Put: map[string]any{}},
		)
	}
	return mapErr(s.durable.StageWithOptions(ctx, ev.Key, body, expected, ev, durable.WriteOptions{
		Token: tokenForIdenticalRetry(expected, body, ev), Additional: actions,
	}))
}

func (s *Store) ApplyOnce(ctx context.Context, inv document.ExpenseDocument, expected int64, consumer, eventID string, payload []byte, rows port.TxRows) (bool, error) {
	body, err := json.Marshal(inv)
	if err != nil {
		return false, err
	}
	actions, err := projectionActions(inv.TenantID, rows)
	if err != nil {
		return false, err
	}
	applied, err := s.durable.ApplyOnceWithOptions(ctx, event.Aggregate(inv.TenantID, inv.ID), consumer, eventID, payload, body, expected,
		durable.WriteOptions{Additional: actions})
	return applied, mapErr(err)
}

func projectionActions(tenant document.TenantID, rows port.TxRows) ([]table.Action, error) {
	var actions []table.Action
	pk := tenantKey(tenant)
	if row := rows.Listing; row.Summary.ID != "" {
		body, err := json.Marshal(row.Summary)
		if err != nil {
			return nil, err
		}
		actions = append(actions, table.Action{Key: table.Key{PK: pk, SK: "INVOICE#" + string(row.Summary.ID)},
			Put: map[string]any{"Body": body, "GSI1PK": pk + "#MONTH#" + string(row.Month), "GSI1SK": row.Sort}})
	}
	if d := rows.Monthly; d != nil {
		descriptor := *d
		descriptor.Count, descriptor.Minor = 0, 0
		body, err := json.Marshal(descriptor)
		if err != nil {
			return nil, err
		}
		actions = append(actions, table.Action{Key: table.Key{PK: pk, SK: "TOTALS#" + string(d.Month) + "#" + d.Bucket()},
			Update: map[string]any{"Body": body}, Add: map[string]int64{"Count": d.Count, "Minor": d.Minor}})
	}
	return actions, nil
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

func (s *Store) Page(ctx context.Context, t document.TenantID, month document.Month, from, to, cursor string, size int) ([]port.ListingRow, string, error) {
	page, err := s.views.QueryPageWithSort(ctx, tenantKey(t)+"#MONTH#"+string(month),
		table.PageOptions{Index: &GSI1, Cursor: cursor, QueryOptions: table.QueryOptions{Descending: true, PageSize: size}},
		table.SortCondition{Operator: table.SortBetween, Value: from + "#", End: to + "$"})
	if err != nil {
		if errors.Is(err, core.ErrInvalidInput) {
			return nil, "", port.ErrInvalidCursor
		}
		return nil, "", err
	}
	rows := make([]port.ListingRow, 0, len(page.Items))
	for _, item := range page.Items {
		var s document.Summary
		if err := json.Unmarshal(item.Body, &s); err != nil {
			return nil, "", err
		}
		rows = append(rows, port.ListingRow{Month: month, Sort: item.GSI1SK, Summary: s})
	}
	return rows, page.Next, nil
}

func (s *Store) MonthlyTotals(ctx context.Context, t document.TenantID, month document.Month) ([]document.MonthlyDelta, error) {
	var out []document.MonthlyDelta
	for row, err := range s.views.Query(ctx, tenantKey(t), table.QueryOptions{SortPrefix: "TOTALS#" + string(month) + "#", PageSize: 100}) {
		if err != nil {
			return nil, err
		}
		var d document.MonthlyDelta
		if err := json.Unmarshal(row.Body, &d); err != nil {
			return nil, err
		}
		d.Count += row.Count
		d.Minor += row.Minor
		out = append(out, d)
	}
	return out, nil
}

func shard(agg string) string {
	h := fnv.New32a()
	h.Write([]byte(agg))
	return fmt.Sprint(h.Sum32() % Shards)
}

func (s *Store) Ping(ctx context.Context) error {
	_, err := s.records.Get(ctx, table.Key{PK: "HEALTH", SK: "HEALTH"})
	if errors.Is(err, core.ErrNotFound) {
		return nil
	}
	return err
}
