package usecase_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/invoice-intake/internal/adapter/event"
	"github.com/skolldire/invoice-intake/internal/adapter/listing"
	"github.com/skolldire/invoice-intake/internal/adapter/memory"
	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/application/usecase"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

var now = time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

var pdf = []byte("%PDF-1.7 invoice")

func usd(m int64) *invoice.Money { return &invoice.Money{Minor: m, Currency: "USD"} }

type harness struct {
	t       *testing.T
	store   *memory.Store
	objects *objects
	ext     *extractor
	cls     *classifier
	request *usecase.RequestUpload
	confirm *usecase.ConfirmUpload
	process *usecase.ProcessInvoice
	list    *usecase.ListInvoices
	report  *usecase.MonthlyReport
	ids     int
}

func newHarness(t *testing.T) *harness {
	h := &harness{t: t, store: memory.New(), objects: newObjects(), cls: &classifier{},
		ext: &extractor{ext: invoice.Extraction{Vendor: "Northwind Cloud Services LLC", DocumentDate: "2026-11-03", Currency: "USD",
			Subtotal: usd(100000), Tax: usd(8000), Total: usd(108000), Items: []invoice.LineItem{{Description: "Hosting", Amount: usd(100000)}}}}}
	clock := func() time.Time { return now }
	h.request = usecase.NewRequestUpload(h.store, h.objects, usecase.UploadConfig{MaxBytes: 1 << 20, URLTTL: time.Minute}, clock,
		func() invoice.ID { h.ids++; return invoice.ID(fmt.Sprintf("inv%08d", h.ids)) })
	h.confirm = usecase.NewConfirmUpload(h.store, h.objects, clock)
	h.process = usecase.NewProcessInvoice(h.store, h.objects, h.ext, h.cls,
		usecase.ProcessConfig{MaxAttempts: 3, MaxExtraction: time.Hour, MaxThrottleWait: 5 * time.Second, ClassifyReserve: 50 * time.Millisecond}, clock)
	h.list = usecase.NewListInvoices(listing.Query{Walker: listing.Walker{Pager: h.store, MaxReads: 3}, Totals: h.store})
	h.report = usecase.NewMonthlyReport(listing.Query{Totals: h.store})
	return h
}

func (h *harness) reserve(key string, body []byte) usecase.RequestUploadOutput {
	h.t.Helper()
	out, err := h.request.Execute(context.Background(), usecase.RequestUploadInput{Tenant: "acme", IdempotencyKey: key, Kind: invoice.KindInvoice,
		Size: int64(len(body)), SHA256: sum(body), MIME: "application/pdf"})
	if err != nil {
		h.t.Fatal(err)
	}
	return out
}

func (h *harness) queued(body []byte) invoice.Invoice {
	h.t.Helper()
	out := h.reserve(fmt.Sprint("key-", h.ids), body)
	h.objects.upload(out.Invoice.Upload.Key, body)
	inv, err := h.confirm.Execute(context.Background(), "acme", out.Invoice.ID, map[string]string{"request_id": "r1"})
	if err != nil {
		h.t.Fatal(err)
	}
	return inv
}

func input(inv invoice.Invoice, attempt int) usecase.ProcessInput {
	payload, _ := json.Marshal(event.InvoiceQueued{EventID: inv.EventID, TenantID: string(inv.TenantID), InvoiceID: string(inv.ID), Kind: string(inv.Kind), VersionID: inv.Upload.VersionID})
	return usecase.ProcessInput{EventID: inv.EventID, TenantID: inv.TenantID, InvoiceID: inv.ID, VersionID: inv.Upload.VersionID, Payload: payload, Attempt: attempt}
}

func (h *harness) load(id invoice.ID) (invoice.Invoice, int64) {
	inv, v, err := h.store.Load(context.Background(), "acme", id)
	if err != nil {
		h.t.Fatal(err)
	}
	return inv, v
}

func (h *harness) published() []outbox.Event {
	var got []outbox.Event
	pub := outbox.PublisherFunc(func(_ context.Context, e outbox.Event) error { got = append(got, e); return nil })
	aggs, _, _ := h.store.Signals(context.Background(), "", 100)
	for _, a := range aggs {
		_ = h.store.Dispatch(context.Background(), a, pub)
	}
	return got
}

func TestRequestUploadIdempotency(t *testing.T) {
	h := newHarness(t)
	first := h.reserve("k1", pdf)
	again := h.reserve("k1", pdf)
	if first.Invoice.ID != again.Invoice.ID || !again.Replay || again.Upload == nil || first.Invoice.Status != invoice.StatusPendingUpload {
		t.Fatalf("replay returned %+v", again)
	}
	_, err := h.request.Execute(context.Background(), usecase.RequestUploadInput{Tenant: "acme", IdempotencyKey: "k1", Kind: invoice.KindReceipt,
		Size: int64(len(pdf)), SHA256: sum(pdf), MIME: "application/pdf"})
	if !errors.Is(err, port.ErrIdempotencyConflict) {
		t.Fatalf("different body: %v", err)
	}
	other, err := h.request.Execute(context.Background(), usecase.RequestUploadInput{Tenant: "globex", IdempotencyKey: "k1", Kind: invoice.KindInvoice,
		Size: int64(len(pdf)), SHA256: sum(pdf), MIME: "application/pdf"})
	if err != nil || other.Invoice.ID == first.Invoice.ID {
		t.Fatalf("keys must be scoped per tenant: %v", err)
	}
	for _, bad := range []usecase.RequestUploadInput{
		{Tenant: "acme", IdempotencyKey: "x", Kind: "bill", Size: 1, SHA256: sum(pdf), MIME: "application/pdf"},
		{Tenant: "acme", IdempotencyKey: "x", Kind: "invoice", Size: 1, SHA256: "nope", MIME: "application/pdf"},
		{Tenant: "acme", IdempotencyKey: "x", Kind: "invoice", Size: 1, SHA256: sum(pdf), MIME: "text/html"},
		{Tenant: "acme", IdempotencyKey: "x", Kind: "invoice", Size: 2 << 20, SHA256: sum(pdf), MIME: "application/pdf"},
		{Tenant: "acme", Kind: "invoice", Size: 1, SHA256: sum(pdf), MIME: "application/pdf"},
	} {
		if _, err := h.request.Execute(context.Background(), bad); !errors.Is(err, invoice.ErrInvalid) {
			t.Errorf("%+v accepted: %v", bad, err)
		}
	}
}

func TestConfirmVerifiesTheUpload(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	out := h.reserve("k", pdf)
	id := out.Invoice.ID
	if _, err := h.confirm.Execute(ctx, "acme", id, nil); !errors.Is(err, port.ErrUploadMissing) {
		t.Fatalf("missing upload: %v", err)
	}
	h.objects.upload(out.Invoice.Upload.Key, []byte("%PDF-tampered!!!"))
	if _, err := h.confirm.Execute(ctx, "acme", id, nil); !errors.Is(err, port.ErrUploadMismatch) {
		t.Fatalf("checksum mismatch: %v", err)
	}
	if inv, _ := h.load(id); inv.Status != invoice.StatusPendingUpload {
		t.Fatal("a checksum mismatch must keep the invoice open for a new upload")
	}
	h.objects.upload(out.Invoice.Upload.Key, pdf)
	inv, err := h.confirm.Execute(ctx, "acme", id, nil)
	if err != nil || inv.Status != invoice.StatusQueued || inv.Upload.VersionID != "v2" {
		t.Fatalf("confirm: %+v %v", inv, err)
	}
	_, version := h.load(id)
	again, err := h.confirm.Execute(ctx, "acme", id, nil)
	if _, v := h.load(id); err != nil || again.EventID != inv.EventID || again.Upload.VersionID != "v2" || v != version {
		t.Fatalf("repeated confirm changed state: %+v %v", again, err)
	}
	if got := h.published(); len(got) != 1 || got[0].ID != inv.EventID || got[0].Headers["tenant_id"] != "acme" {
		t.Fatalf("published %+v", got)
	}
	if _, err := h.confirm.Execute(ctx, "globex", id, nil); !errors.Is(err, port.ErrNotFound) {
		t.Fatalf("other tenant: %v", err)
	}
}

func TestConfirmRejectsWrongFileType(t *testing.T) {
	h := newHarness(t)
	png := []byte("\x89PNG\r\n\x1a\nnot a pdf")
	out := h.reserve("k", png)
	h.objects.upload(out.Invoice.Upload.Key, png)
	inv, err := h.confirm.Execute(context.Background(), "acme", out.Invoice.ID, nil)
	if !errors.Is(err, usecase.ErrContentTypeMismatch) || inv.Status != invoice.StatusFailed || inv.FailureReason != "content_type_mismatch" {
		t.Fatalf("got %+v %v", inv, err)
	}
	if _, err := h.confirm.Execute(context.Background(), "acme", out.Invoice.ID, nil); !errors.Is(err, usecase.ErrContentTypeMismatch) {
		t.Fatalf("repeat: %v", err)
	}
	if got := h.published(); len(got) != 0 {
		t.Fatalf("rejected upload was queued: %+v", got)
	}
	r, _ := h.report.Execute(context.Background(), "acme", "2026-11")
	if r.Failed != 1 {
		t.Fatalf("report %+v", r)
	}
}

func TestConfirmRequiresVersionedBucket(t *testing.T) {
	h := newHarness(t)
	h.objects.unversioned = true
	out := h.reserve("k", pdf)
	h.objects.upload(out.Invoice.Upload.Key, pdf)
	if _, err := h.confirm.Execute(context.Background(), "acme", out.Invoice.ID, nil); !errors.Is(err, port.ErrStorageMisconfig) {
		t.Fatalf("got %v", err)
	}
}

func TestProcessEndToEndAndDuplicateDelivery(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	inv := h.queued(pdf)
	if err := h.process.Execute(ctx, input(inv, 1)); err != nil {
		t.Fatal(err)
	}
	done, version := h.load(inv.ID)
	if done.Status != invoice.StatusProcessed || done.Classification.Category != invoice.CategorySoftware || done.JobID == "" || len(done.Anomalies) != 0 {
		t.Fatalf("unexpected %+v", done)
	}
	if h.objects.artifacts[usecase.ArtifactKey("acme", inv.ID)] == nil {
		t.Fatal("full extraction not stored")
	}
	// A redelivery after the terminal commit calls no provider and changes nothing.
	starts, calls := h.ext.starts, h.cls.calls
	if err := h.process.Execute(ctx, input(inv, 2)); err != nil {
		t.Fatal(err)
	}
	if _, v := h.load(inv.ID); v != version || h.ext.starts != starts || h.cls.calls != calls {
		t.Fatal("duplicate delivery had effects")
	}
	r, _ := h.report.Execute(ctx, "acme", "2026-11")
	if len(r.Currencies) != 1 || r.Currencies[0].TotalMinor != 108000 || r.Currencies[0].Count != 1 {
		t.Fatalf("report %+v", r)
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

// losingStore drops the first start checkpoint, as if the process crashed
// after Textract accepted the job and before the transaction committed.
type losingStore struct {
	*memory.Store
	lost bool
}

func (l *losingStore) ApplyOnce(ctx context.Context, inv invoice.Invoice, v int64, consumer, id string, p []byte, rows port.TxRows) (bool, error) {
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
	process := usecase.NewProcessInvoice(lossy, h.objects, h.ext, h.cls, usecase.ProcessConfig{MaxAttempts: 3, MaxExtraction: time.Hour}, func() time.Time { return now })
	if err := process.Execute(ctx, input(inv, 1)); err == nil {
		t.Fatal("expected the lost checkpoint to surface as a retryable error")
	}
	if cur, _ := h.load(inv.ID); cur.Status != invoice.StatusQueued || cur.JobID != "" {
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
	if done, _ := h.load(inv.ID); done.Status != invoice.StatusProcessed || done.JobID != "job-"+usecase.ExtractionToken("acme", inv.ID, inv.Upload.VersionID)[:8] {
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
	if done, _ := h.load(inv.ID); done.Status != invoice.StatusFailed || done.FailureReason != "extraction_timeout" {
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
	if done, _ := h.load(inv.ID); done.Status != invoice.StatusFailed || done.FailureReason != "invalid_document" {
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
	if done.Status != invoice.StatusProcessed || done.Classification.Category != invoice.CategoryOther || done.Anomalies[0] != invoice.AnomalyClassificationFailed {
		t.Fatalf("unexpected %+v", done)
	}
}

func TestListFillsPagesAcrossMonthsWithFilters(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	dates := []string{"2026-09-10", "2026-10-05", "2026-10-20", "2026-11-01", "2026-11-03", "2026-11-25"}
	for i, d := range dates {
		h.ext.ext.DocumentDate = d
		inv := h.queued([]byte(fmt.Sprint("%PDF- doc ", i)))
		if err := h.process.Execute(ctx, input(inv, 1)); err != nil {
			t.Fatal(err)
		}
	}
	f := port.ListFilter{From: "2026-10-06", To: "2026-11-24"}
	var got []string
	cursor := ""
	for range 10 {
		page, err := h.list.Execute(ctx, "acme", f, cursor, 2)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range page.Items {
			got = append(got, s.Date)
		}
		if cursor = page.Next; cursor == "" {
			break
		}
	}
	if fmt.Sprint(got) != "[2026-11-03 2026-11-01 2026-10-20]" {
		t.Fatalf("got %v", got)
	}
	if _, err := h.list.Execute(ctx, "acme", port.ListFilter{From: "2026-10-01", To: "2026-11-30", Kind: invoice.KindReceipt}, "", 5); err != nil {
		t.Fatal(err)
	}
	page, _ := h.list.Execute(ctx, "acme", f, "", 1)
	if _, err := h.list.Execute(ctx, "acme", port.ListFilter{From: f.From, To: f.To, Category: invoice.CategoryFood}, page.Next, 1); !errors.Is(err, port.ErrInvalidCursor) {
		t.Fatalf("cursor reused with other filters: %v", err)
	}
	if _, err := h.list.Execute(ctx, "globex", f, page.Next, 1); !errors.Is(err, port.ErrInvalidCursor) {
		t.Fatalf("cursor reused by another tenant: %v", err)
	}
	empty, err := h.list.Execute(ctx, "acme", port.ListFilter{From: f.From, To: f.To, Category: invoice.CategoryFood}, "", 5)
	if err != nil || len(empty.Items) != 0 {
		t.Fatalf("category filter: %+v %v", empty, err)
	}
}
