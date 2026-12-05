package dynamo_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/skolldire/go-engine/aws/durable"
	"github.com/skolldire/go-engine/aws/table"
	"github.com/skolldire/go-engine/aws/table/tabletest"
	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/invoice-intake/invoice-api/internal/adapter/dynamo"
	"github.com/skolldire/invoice-intake/invoice-api/internal/adapter/event"
	"github.com/skolldire/invoice-intake/invoice-api/internal/application/port"
	"github.com/skolldire/invoice-intake/invoice-api/internal/application/usecase"
	"github.com/skolldire/invoice-intake/invoice-api/internal/domain/document"
	"github.com/skolldire/invoice-intake/invoice-api/internal/testenv"
)

var now = time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

type fixture struct {
	store   *dynamo.Store
	records *table.Client[durable.Record]
	views   *table.Client[dynamo.ListingItem]
}

func setup(t *testing.T) fixture {
	t.Helper()
	session := testenv.Session(t)
	name := testenv.Name(t, "t")
	if err := dynamo.CreateTable(t.Context(), dynamodb.NewFromConfig(session.Raw()), name); err != nil {
		t.Fatal(err)
	}
	records, err := table.New[durable.Record](session, table.Config{Name: name}, table.Dependencies{})
	if err != nil {
		t.Fatal(err)
	}
	views, err := table.New[dynamo.ListingItem](session, table.Config{Name: name}, table.Dependencies{})
	if err != nil {
		t.Fatal(err)
	}
	store, err := dynamo.New(records, views)
	if err != nil {
		t.Fatal(err)
	}
	return fixture{store, records, views}
}

func (f fixture) seed(t *testing.T, inv document.ExpenseDocument) {
	t.Helper()
	d, _ := durable.New(f.records)
	body, _ := json.Marshal(inv)
	if err := d.Stage(t.Context(), event.Aggregate(inv.TenantID, inv.ID), body, 0, outbox.Event{ID: "seed", Topic: "test.seed"}, ""); err != nil {
		t.Fatal(err)
	}
}

func pending(t *testing.T) document.ExpenseDocument {
	id := document.ID(fmt.Sprintf("%016x", time.Now().UnixNano()))
	inv, err := document.New("acme", id, document.KindInvoice, document.Upload{Key: "k", MIME: "application/pdf", Size: 1, SHA256: "x"}, now)
	if err != nil {
		t.Fatal(err)
	}
	return inv
}

func TestDurableOperationsOnEmulator(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	inv := pending(t)
	if _, _, err := f.store.Load(ctx, "acme", inv.ID); !errors.Is(err, port.ErrNotFound) {
		t.Fatalf("missing invoice: %v", err)
	}
	f.seed(t, inv)
	if err := inv.Queue("v1", "e", usecase.QueuedEventID(inv.TenantID, inv.ID), now); err != nil {
		t.Fatal(err)
	}
	if err := f.store.StageQueued(ctx, inv, 1, map[string]string{"request_id": "r"}, port.TxRows{}); err != nil {
		t.Fatal(err)
	}
	if err := f.store.StageQueued(ctx, inv, 1, nil, port.TxRows{}); !errors.Is(err, port.ErrVersionConflict) {
		t.Fatalf("stale stage: %v", err)
	}
	if _, _, err := f.store.Load(ctx, "globex", inv.ID); !errors.Is(err, port.ErrNotFound) {
		t.Fatalf("tenant isolation: %v", err)
	}

	var published []outbox.Event
	pub := outbox.PublisherFunc(func(_ context.Context, e outbox.Event) error { published = append(published, e); return nil })
	agg := event.Aggregate(inv.TenantID, inv.ID)
	d, err := durable.New(f.records)
	if err != nil {
		t.Fatal(err)
	}
	dispatch := func(ctx context.Context, publisher outbox.Publisher) error {
		_, err := d.DispatchPage(ctx, agg, "", 25, publisher)
		return err
	}
	if err := dispatch(ctx, pub); err != nil {
		t.Fatal(err)
	}

	var queued *outbox.Event
	for i := range published {
		if published[i].ID == inv.EventID {
			queued = &published[i]
		}
	}
	if len(published) != 2 || queued == nil || queued.Headers["tenant_id"] != "acme" || queued.Headers["request_id"] != "r" {
		t.Fatalf("published %+v", published)
	}
	if err := dispatch(ctx, pub); err != nil || len(published) != 2 {
		t.Fatalf("acknowledged events were published again: %d %v", len(published), err)
	}

	payload := []byte(`{"event_id":"x"}`)
	inv.Status, inv.JobID = document.StatusProcessing, "job-1"
	applied, err := f.store.ApplyOnce(ctx, inv, 2, "invoice-worker/start", inv.EventID, payload, port.TxRows{})
	if err != nil || !applied {
		t.Fatalf("first apply: %v %v", applied, err)
	}
	applied, err = f.store.ApplyOnce(ctx, inv, 2, "invoice-worker/start", inv.EventID, payload, port.TxRows{})
	if err != nil || applied {
		t.Fatalf("replay must be a no-op: %v %v", applied, err)
	}
	if _, err := f.store.ApplyOnce(ctx, inv, 2, "invoice-worker/start", inv.EventID, []byte(`{"event_id":"y"}`), port.TxRows{}); !errors.Is(err, port.ErrEventConflict) {
		t.Fatalf("reused id with another payload: %v", err)
	}
	got, v, err := f.store.Load(ctx, "acme", inv.ID)
	if err != nil || v != 3 || got.JobID != "job-1" || got.Status != document.StatusProcessing {
		t.Fatalf("state %+v v%d %v", got, v, err)
	}
	if err := f.store.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestReserveAtomicallyOnEmulator(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	inv := pending(t)
	idem := port.Idempotency{KeyHash: "request-key", RequestHash: "same-body"}
	if got, replay, err := f.store.Reserve(ctx, inv, idem); err != nil || replay || got.ID != inv.ID {
		t.Fatalf("reserve: %s %v %v", got.ID, replay, err)
	}
	other := pending(t)
	if got, replay, err := f.store.Reserve(ctx, other, idem); err != nil || !replay || got.ID != inv.ID {
		t.Fatalf("replay: %s %v %v", got.ID, replay, err)
	}
	idem.RequestHash = "different-body"
	if _, _, err := f.store.Reserve(ctx, other, idem); !errors.Is(err, port.ErrIdempotencyConflict) {
		t.Fatalf("conflict: %v", err)
	}
	if _, _, err := f.store.Load(ctx, inv.TenantID, other.ID); !errors.Is(err, port.ErrNotFound) {
		t.Fatalf("losing reservation created state: %v", err)
	}
	_, version, err := f.store.Load(ctx, inv.TenantID, inv.ID)
	if err != nil || version != 1 {
		t.Fatalf("reserved version: %d %v", version, err)
	}
}

func TestListingPagerOnEmulator(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	for _, d := range []string{"2026-11-01", "2026-11-15", "2026-11-30", "2026-10-31"} {
		s := document.Summary{ID: document.ID("id" + d[8:] + d[5:7] + "0000"), Kind: document.KindInvoice, Status: document.StatusProcessed, Date: d}
		body, _ := json.Marshal(s)
		item := dynamo.ListingItem{PK: "TENANT#acme", SK: "INVOICE#" + string(s.ID), GSI1PK: "TENANT#acme#MONTH#" + d[:7], GSI1SK: d + "#" + string(s.ID), Body: body}
		if err := f.views.Put(ctx, item); err != nil {
			t.Fatal(err)
		}
	}
	rows, next, err := f.store.Page(ctx, "acme", "2026-11", "2026-11-01", "2026-11-30", "", 2)
	if err != nil || len(rows) != 2 || rows[0].Summary.Date != "2026-11-30" || next == "" {
		t.Fatalf("first page %+v %q %v", rows, next, err)
	}
	rows, _, err = f.store.Page(ctx, "acme", "2026-11", "2026-11-01", "2026-11-30", next, 2)
	if err != nil || len(rows) != 1 || rows[0].Summary.Date != "2026-11-01" {
		t.Fatalf("second page %+v %v", rows, err)
	}
	bounded, _, err := f.store.Page(ctx, "acme", "2026-11", "2026-11-02", "2026-11-29", "", 10)
	if err != nil || len(bounded) != 1 || bounded[0].Summary.Date != "2026-11-15" {
		t.Fatalf("sort-key range %+v %v", bounded, err)
	}

	if _, _, err := f.store.Page(ctx, "globex", "2026-11", "2026-11-01", "2026-11-30", next, 2); !errors.Is(err, port.ErrInvalidCursor) {
		t.Fatalf("cursor reused for another tenant: %v", err)
	}
}

func TestTerminalProjectionIsAppliedOnce(t *testing.T) {
	ctx := t.Context()
	records := tabletest.New(func(r durable.Record) table.Key { return table.Key{PK: r.PK, SK: r.SK} })
	views := tabletest.New(func(r dynamo.ListingItem) table.Key { return table.Key{PK: r.PK, SK: r.SK} })
	store, err := dynamo.New(records, views)
	if err != nil {
		t.Fatal(err)
	}
	inv := pending(t)
	idem := port.Idempotency{KeyHash: "key", RequestHash: "body"}
	if _, _, err := store.Reserve(ctx, inv, idem); err != nil {
		t.Fatal(err)
	}
	if err := inv.Fail("invalid_document", now); err != nil {
		t.Fatal(err)
	}
	delta, _ := inv.MonthlyDelta()
	rows := port.TxRows{Listing: usecase.ListingFor(inv), Monthly: &delta}
	for _, want := range []bool{true, false} {
		got, err := store.ApplyOnce(ctx, inv, 1, "consumer", "event", []byte("same payload"), rows)
		if err != nil || got != want {
			t.Fatalf("apply result %v, want %v: %v", got, want, err)
		}
	}
	// The transaction goes through the record client, backed by the same DynamoDB
	// table as the projection reader in production.
	key := table.Key{PK: "TENANT#acme", SK: "TOTALS#2026-11#failed##"}
	_, err = records.Get(ctx, key)
	if err != nil {
		t.Fatalf("monthly projection was not written: %v", err)
	}
}
