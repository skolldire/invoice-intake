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
	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/invoice-intake/internal/adapter/dynamo"
	"github.com/skolldire/invoice-intake/internal/adapter/event"
	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/application/usecase"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
	"github.com/skolldire/invoice-intake/internal/testenv"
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

// seed creates version 1 through the public durable API. Production code waits
// for durable.Create instead (port.InvoiceReservations).
func (f fixture) seed(t *testing.T, inv invoice.Invoice) {
	t.Helper()
	d, _ := durable.New(f.records)
	body, _ := json.Marshal(inv)
	if err := d.Stage(t.Context(), event.Aggregate(inv.TenantID, inv.ID), body, 0, outbox.Event{ID: "seed", Topic: "test.seed"}, ""); err != nil {
		t.Fatal(err)
	}
}

// pending uses a fresh ID per run: DynamoDB client tokens are scoped to the
// account and region, not the table, for ten minutes.
func pending(t *testing.T) invoice.Invoice {
	id := invoice.ID(fmt.Sprintf("%016x", time.Now().UnixNano()))
	inv, err := invoice.New("acme", id, invoice.KindInvoice, invoice.Upload{Key: "k", MIME: "application/pdf", Size: 1, SHA256: "x"}, now)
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
	if err := f.store.Dispatch(ctx, agg, pub); err != nil {
		t.Fatal(err)
	}
	// durable dispatches in sort-key (event ID) order, not staging order; each
	// invoice emits a single invoice.queued event, so order never matters here.
	var queued *outbox.Event
	for i := range published {
		if published[i].ID == inv.EventID {
			queued = &published[i]
		}
	}
	if len(published) != 2 || queued == nil || queued.Headers["tenant_id"] != "acme" || queued.Headers["request_id"] != "r" {
		t.Fatalf("published %+v", published)
	}
	if err := f.store.Dispatch(ctx, agg, pub); err != nil || len(published) != 2 {
		t.Fatalf("acknowledged events were published again: %d %v", len(published), err)
	}

	payload := []byte(`{"event_id":"x"}`)
	if err := inv.StartProcessing("job-1", now); err != nil {
		t.Fatal(err)
	}
	applied, err := f.store.ApplyOnce(ctx, inv, 2, usecase.ConsumerStart, inv.EventID, payload, port.TxRows{})
	if err != nil || !applied {
		t.Fatalf("first apply: %v %v", applied, err)
	}
	applied, err = f.store.ApplyOnce(ctx, inv, 2, usecase.ConsumerStart, inv.EventID, payload, port.TxRows{})
	if err != nil || applied {
		t.Fatalf("replay must be a no-op: %v %v", applied, err)
	}
	if _, err := f.store.ApplyOnce(ctx, inv, 2, usecase.ConsumerStart, inv.EventID, []byte(`{"event_id":"y"}`), port.TxRows{}); !errors.Is(err, port.ErrEventConflict) {
		t.Fatalf("reused id with another payload: %v", err)
	}
	got, v, err := f.store.Load(ctx, "acme", inv.ID)
	if err != nil || v != 3 || got.JobID != "job-1" || got.Status != invoice.StatusProcessing {
		t.Fatalf("state %+v v%d %v", got, v, err)
	}
	status, _, err := f.store.Status(ctx, agg)
	if err != nil || status != invoice.StatusProcessing {
		t.Fatalf("status %s %v", status, err)
	}
	if err := f.store.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestPendingEngineCapabilitiesAreExplicit(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	inv := pending(t)
	if _, _, err := f.store.Reserve(ctx, inv, port.Idempotency{}); !errors.Is(err, port.ErrAwaitingEngine) {
		t.Fatalf("reserve: %v", err)
	}
	f.seed(t, inv)
	_ = inv.Queue("v1", "e", "evt", now)
	if err := f.store.StageQueued(ctx, inv, 1, nil, port.TxRows{Signal: true}); !errors.Is(err, port.ErrAwaitingEngine) {
		t.Fatalf("stage with rows: %v", err)
	}
	if _, v, _ := f.store.Load(ctx, "acme", inv.ID); v != 1 {
		t.Fatal("a refused write must not commit anything")
	}
}

func TestListingPagerOnEmulator(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	for _, d := range []string{"2026-11-01", "2026-11-15", "2026-11-30", "2026-10-31"} {
		s := invoice.Summary{ID: invoice.ID("id" + d[8:] + d[5:7] + "0000"), Kind: invoice.KindInvoice, Status: invoice.StatusProcessed, Date: d}
		body, _ := json.Marshal(s)
		item := dynamo.ListingItem{PK: "TENANT#acme", SK: "INVOICE#" + string(s.ID), GSI1PK: "TENANT#acme#MONTH#" + d[:7], GSI1SK: d + "#" + string(s.ID), Body: body}
		if err := f.views.Put(ctx, item); err != nil {
			t.Fatal(err)
		}
	}
	rows, next, err := f.store.Page(ctx, "acme", "2026-11", "", 2)
	if err != nil || len(rows) != 2 || rows[0].Summary.Date != "2026-11-30" || next == "" {
		t.Fatalf("first page %+v %q %v", rows, next, err)
	}
	rows, _, err = f.store.Page(ctx, "acme", "2026-11", next, 2)
	if err != nil || len(rows) != 1 || rows[0].Summary.Date != "2026-11-01" {
		t.Fatalf("second page %+v %v", rows, err)
	}
	if _, _, err := f.store.Page(ctx, "globex", "2026-11", next, 2); !errors.Is(err, port.ErrInvalidCursor) {
		t.Fatalf("cursor reused for another tenant: %v", err)
	}
}
