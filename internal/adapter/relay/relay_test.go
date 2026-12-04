package relay_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/invoice-intake/internal/adapter/event"
	"github.com/skolldire/invoice-intake/internal/adapter/memory"
	"github.com/skolldire/invoice-intake/internal/adapter/relay"
	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

var now = time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

func reserve(t *testing.T, s *memory.Store, id invoice.ID, created time.Time) invoice.Invoice {
	t.Helper()
	inv, _ := invoice.New("acme", id, invoice.KindInvoice, invoice.Upload{Key: "k", MIME: "application/pdf", Size: 1, SHA256: "x"}, created)
	if _, _, err := s.Reserve(context.Background(), inv, port.Idempotency{KeyHash: string(id), RequestHash: "r"}); err != nil {
		t.Fatal(err)
	}
	return inv
}

func stage(t *testing.T, s *memory.Store, inv invoice.Invoice, signal bool) invoice.Invoice {
	t.Helper()
	_ = inv.Queue("v1", "e", "evt-"+string(inv.ID), now)
	if err := s.StageQueued(context.Background(), inv, 1, nil, port.TxRows{Signal: signal}); err != nil {
		t.Fatal(err)
	}
	return inv
}

type recorder struct {
	ids  []string
	fail int
}

func (r *recorder) Publish(_ context.Context, e outbox.Event) error {
	if r.fail > 0 {
		r.fail--
		return errors.New("sqs unavailable")
	}
	r.ids = append(r.ids, e.ID)
	return nil
}

func newRelay(s *memory.Store, pub outbox.Publisher) *relay.Relay {
	return relay.New(s, pub, relay.Config{PageSize: 1, ReservationTTL: time.Hour}, func() time.Time { return now }, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestSignalsAreRetriedUntilPublished(t *testing.T) {
	s := memory.New()
	ctx := context.Background()
	inv := stage(t, s, reserve(t, s, "aaaaaaaa", now), true)
	pub := &recorder{fail: 1}
	r := newRelay(s, pub)
	if err := r.DispatchSignals(ctx); err == nil {
		t.Fatal("publish failure must surface")
	}
	if err := r.DispatchSignals(ctx); err != nil || len(pub.ids) != 1 || pub.ids[0] != inv.EventID {
		t.Fatalf("published %v: %v", pub.ids, err)
	}
	if aggs, _, _ := s.Signals(ctx, "", 10); len(aggs) != 0 {
		t.Fatalf("signal not cleared: %v", aggs)
	}
	if err := r.DispatchSignals(ctx); err != nil || len(pub.ids) != 1 {
		t.Fatal("event published twice")
	}
}

func TestReconcileRecoversLostSignalsAndRetires(t *testing.T) {
	s := memory.New()
	ctx := context.Background()
	lost := stage(t, s, reserve(t, s, "bbbbbbbb", now), false) // staged, signal missing
	reserve(t, s, "cccccccc", now.Add(-2*time.Hour))           // abandoned reservation
	reserve(t, s, "dddddddd", now)                             // recent reservation
	failed := reserve(t, s, "eeeeeeee", now)
	_ = failed.Fail("content_type_mismatch", now)
	if _, err := s.ApplyOnce(ctx, failed, 1, "test", "x", nil, port.TxRows{}); err != nil {
		t.Fatal(err)
	}
	pub := &recorder{}
	if err := newRelay(s, pub).Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if len(pub.ids) != 1 || pub.ids[0] != lost.EventID {
		t.Fatalf("published %v", pub.ids)
	}
	aggs, _, _ := s.Registered(ctx, "", 10)
	want := []string{event.Aggregate("acme", "bbbbbbbb"), event.Aggregate("acme", "dddddddd")}
	if len(aggs) != 2 || aggs[0] != want[0] || aggs[1] != want[1] {
		t.Fatalf("registry %v, want %v", aggs, want)
	}
}
