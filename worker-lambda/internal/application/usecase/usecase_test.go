package usecase_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/skolldire/invoice-intake/worker-lambda/internal/adapter/event"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/application/port"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/application/usecase"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/domain/document"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/testfixture/memory"
)

var now = time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

var pdf = []byte("%PDF-1.7 invoice")

func usd(m int64) *document.Money { return &document.Money{Minor: m, Currency: "USD"} }

type harness struct {
	t       *testing.T
	store   *memory.Store
	objects *objects
	ext     *extractor
	cls     *classifier
	process *usecase.ProcessDocument
	ids     int
}

func newHarness(t *testing.T) *harness {
	h := &harness{t: t, store: memory.New(), objects: newObjects(), cls: &classifier{},
		ext: &extractor{ext: document.Extraction{Vendor: "Northwind Cloud Services LLC", DocumentDate: "2026-11-03", Currency: "USD",
			Subtotal: usd(100000), Tax: usd(8000), Total: usd(108000), Items: []document.LineItem{{Description: "Hosting", Amount: usd(100000)}}}}}
	clock := func() time.Time { return now }
	h.process = usecase.NewProcessDocument(h.store, h.objects, h.ext, h.cls,
		usecase.ProcessConfig{MaxAttempts: 3, MaxExtraction: time.Hour, MaxThrottleWait: 5 * time.Second, ClassifyReserve: 50 * time.Millisecond}, clock)
	return h
}

func (h *harness) queued(body []byte) document.ExpenseDocument {
	h.t.Helper()
	h.ids++
	id := document.ID(fmt.Sprintf("inv%08d", h.ids))
	inv, err := document.New("acme", id, document.KindInvoice, document.Upload{Key: "fixture/" + string(id), MIME: "application/pdf", Size: int64(len(body)), SHA256: sum(body)}, now)
	if err != nil {
		h.t.Fatal(err)
	}
	if err := inv.Queue("v1", "etag", "invoice.queued."+string(id), now); err != nil {
		h.t.Fatal(err)
	}
	if err := h.store.SeedQueued(inv); err != nil {
		h.t.Fatal(err)
	}
	return inv
}

func input(inv document.ExpenseDocument, attempt int) usecase.ProcessInput {
	payload, _ := json.Marshal(event.DocumentQueued{EventID: inv.EventID, TenantID: string(inv.TenantID), InvoiceID: string(inv.ID), Kind: string(inv.Kind), VersionID: inv.Upload.VersionID})
	return usecase.ProcessInput{EventID: inv.EventID, TenantID: inv.TenantID, DocumentID: inv.ID, VersionID: inv.Upload.VersionID, Payload: payload, Attempt: attempt}
}

func (h *harness) load(id document.ID) (document.ExpenseDocument, int64) {
	inv, v, err := h.store.Load(context.Background(), "acme", id)
	if err != nil {
		h.t.Fatal(err)
	}
	return inv, v
}

func TestProcessEndToEndAndDuplicateDelivery(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	inv := h.queued(pdf)
	if err := h.process.Execute(ctx, input(inv, 1)); err != nil {
		t.Fatal(err)
	}
	done, version := h.load(inv.ID)
	if done.Status != document.StatusProcessed || done.Classification.Category != document.CategorySoftware || done.JobID == "" || len(done.Anomalies) != 0 {
		t.Fatalf("unexpected %+v", done)
	}
	if h.objects.artifacts[usecase.ArtifactKey("acme", inv.ID)] == nil {
		t.Fatal("full extraction not stored")
	}

	starts, calls := h.ext.starts, h.cls.calls
	if err := h.process.Execute(ctx, input(inv, 2)); err != nil {
		t.Fatal(err)
	}
	if _, v := h.load(inv.ID); v != version || h.ext.starts != starts || h.cls.calls != calls {
		t.Fatal("duplicate delivery had effects")
	}
	rows, _ := h.store.MonthlyTotals(ctx, "acme", "2026-11")
	if len(rows) != 1 || rows[0].Minor != 108000 || rows[0].Count != 1 {
		t.Fatalf("monthly totals %+v", rows)
	}
	tampered := input(inv, 3)
	tampered.Payload = []byte(`{"other":true}`)
	if err := h.process.Execute(ctx, tampered); err != nil {
		t.Fatalf("terminal invoices ignore redeliveries: %v", err)
	}
}

func TestReusedEventIDWithDifferentPayloadConflicts(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	inv := h.queued(pdf)
	h.ext.pending = 5
	if err := h.process.Execute(ctx, input(inv, 1)); !errors.Is(err, port.ErrExtractionPending) {
		t.Fatal(err)
	}
	started, v := h.load(inv.ID)
	started.JobID = "other-job"
	_, err := h.store.ApplyOnce(ctx, started, v, usecase.ConsumerStart, inv.EventID, []byte("different"), port.TxRows{})
	if !errors.Is(err, port.ErrEventConflict) {
		t.Fatalf("got %v", err)
	}
}

type losingStore struct {
	*memory.Store
	lost bool
}

func (l *losingStore) ApplyOnce(ctx context.Context, inv document.ExpenseDocument, v int64, consumer, id string, p []byte, rows port.TxRows) (bool, error) {
	if consumer == usecase.ConsumerStart && !l.lost {
		l.lost = true
		return false, errors.New("crash before commit")
	}
	return l.Store.ApplyOnce(ctx, inv, v, consumer, id, p, rows)
}

func TestLostCheckpointRestartsWithTheSameToken(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	inv := h.queued(pdf)
	lossy := &losingStore{Store: h.store}
	process := usecase.NewProcessDocument(lossy, h.objects, h.ext, h.cls, usecase.ProcessConfig{MaxAttempts: 3, MaxExtraction: time.Hour}, func() time.Time { return now })
	if err := process.Execute(ctx, input(inv, 1)); err == nil {
		t.Fatal("expected the lost checkpoint to surface as a retryable error")
	}
	if cur, _ := h.load(inv.ID); cur.Status != document.StatusQueued || cur.JobID != "" {
		t.Fatalf("checkpoint should be lost: %+v", cur)
	}
	if err := process.Execute(ctx, input(inv, 2)); err != nil {
		t.Fatal(err)
	}
	if h.ext.starts != 2 || len(h.ext.jobs) != 1 {
		t.Fatalf("restart must reuse the job: %d starts, %d jobs", h.ext.starts, len(h.ext.jobs))
	}
}

func TestStartRetriesAfterLostCheckpoint(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	inv := h.queued(pdf)
	h.ext.startErr = errors.New("connection reset after accept")
	if err := h.process.Execute(ctx, input(inv, 1)); err == nil {
		t.Fatal("expected a retryable error")
	}
	h.ext.startErr = nil
	if err := h.process.Execute(ctx, input(inv, 2)); err != nil {
		t.Fatal(err)
	}
	if done, _ := h.load(inv.ID); done.Status != document.StatusProcessed || done.JobID != "job-"+usecase.ExtractionToken("acme", inv.ID, inv.Upload.VersionID)[:8] {
		t.Fatalf("unexpected %+v", done)
	}
}

func TestExtractionBudget(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	inv := h.queued(pdf)
	h.ext.pending = 100
	for attempt := 1; attempt < 3; attempt++ {
		if err := h.process.Execute(ctx, input(inv, attempt)); !errors.Is(err, port.ErrExtractionPending) {
			t.Fatalf("attempt %d: %v", attempt, err)
		}
	}
	if err := h.process.Execute(ctx, input(inv, 3)); err != nil {
		t.Fatal(err)
	}
	if done, _ := h.load(inv.ID); done.Status != document.StatusFailed || done.FailureReason != "extraction_timeout" {
		t.Fatalf("unexpected %+v", done)
	}
}

func TestInvalidDocumentFails(t *testing.T) {
	h := newHarness(t)
	inv := h.queued(pdf)
	h.ext.startErr = port.ErrInvalidDocument
	if err := h.process.Execute(context.Background(), input(inv, 1)); err != nil {
		t.Fatal(err)
	}
	if done, _ := h.load(inv.ID); done.Status != document.StatusFailed || done.FailureReason != "invalid_document" {
		t.Fatalf("unexpected %+v", done)
	}
}

func TestThrottlingWaitsOnlyWithinBudget(t *testing.T) {
	short := &port.ThrottledError{RetryAfter: 10 * time.Millisecond}
	t.Run("short hint fits", func(t *testing.T) {
		h := newHarness(t)
		inv := h.queued(pdf)
		h.cls.results = []error{short}
		if err := h.process.Execute(context.Background(), input(inv, 1)); err != nil || h.cls.calls != 2 {
			t.Fatalf("err %v after %d calls", err, h.cls.calls)
		}
	})
	t.Run("deadline too close", func(t *testing.T) {
		h := newHarness(t)
		inv := h.queued(pdf)
		h.cls.results = []error{short}
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		var th *port.ThrottledError
		if err := h.process.Execute(ctx, input(inv, 1)); !errors.As(err, &th) || h.cls.calls != 1 {
			t.Fatalf("err %v after %d calls", err, h.cls.calls)
		}
	})
	t.Run("long hint", func(t *testing.T) {
		h := newHarness(t)
		inv := h.queued(pdf)
		h.cls.results = []error{&port.ThrottledError{RetryAfter: 30 * time.Second}}
		start := time.Now()
		var th *port.ThrottledError
		if err := h.process.Execute(context.Background(), input(inv, 1)); !errors.As(err, &th) || time.Since(start) > time.Second {
			t.Fatalf("err %v", err)
		}
	})
}

func TestClassificationFailureKeepsExtraction(t *testing.T) {
	h := newHarness(t)
	inv := h.queued(pdf)
	h.cls.results = []error{port.ErrClassification}
	if err := h.process.Execute(context.Background(), input(inv, 1)); err != nil {
		t.Fatal(err)
	}
	done, _ := h.load(inv.ID)
	if done.Status != document.StatusProcessed || done.Classification.Category != document.CategoryOther || done.Anomalies[0] != document.AnomalyClassificationFailed {
		t.Fatalf("unexpected %+v", done)
	}
}
