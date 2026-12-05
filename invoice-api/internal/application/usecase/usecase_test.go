package usecase_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/invoice-intake/invoice-api/internal/adapter/listing"
	"github.com/skolldire/invoice-intake/invoice-api/internal/application/port"
	"github.com/skolldire/invoice-intake/invoice-api/internal/application/usecase"
	"github.com/skolldire/invoice-intake/invoice-api/internal/domain/document"
	"github.com/skolldire/invoice-intake/invoice-api/internal/testfixture/memory"
)

var now = time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

var pdf = []byte("%PDF-1.7 invoice")

func usd(m int64) *document.Money { return &document.Money{Minor: m, Currency: "USD"} }

type harness struct {
	t       *testing.T
	store   *memory.Store
	objects *objects
	request *usecase.RequestUpload
	confirm *usecase.ConfirmUpload
	list    *usecase.ListDocuments
	ids     int
}

func newHarness(t *testing.T) *harness {
	h := &harness{t: t, store: memory.New(), objects: newObjects()}
	clock := func() time.Time { return now }
	h.request = usecase.NewRequestUpload(h.store, h.objects, usecase.UploadConfig{MaxBytes: 1 << 20, URLTTL: time.Minute}, clock,
		func() document.ID { h.ids++; return document.ID(fmt.Sprintf("inv%08d", h.ids)) })
	h.confirm = usecase.NewConfirmUpload(h.store, h.objects, clock)
	h.list = usecase.NewListDocuments(listing.Query{Walker: listing.Walker{Pager: h.store, MaxReads: 3}, Totals: h.store})
	return h
}

func (h *harness) reserve(key string, body []byte) usecase.RequestUploadOutput {
	h.t.Helper()
	out, err := h.request.Execute(context.Background(), usecase.RequestUploadInput{Tenant: "acme", IdempotencyKey: key, Kind: document.KindInvoice,
		Size: int64(len(body)), SHA256: sum(body), MIME: "application/pdf"})
	if err != nil {
		h.t.Fatal(err)
	}
	return out
}

func (h *harness) queued(body []byte) document.ExpenseDocument {
	h.t.Helper()
	out := h.reserve(fmt.Sprint("key-", h.ids), body)
	h.objects.upload(out.Document.Upload.Key, body)
	inv, err := h.confirm.Execute(context.Background(), "acme", out.Document.ID, map[string]string{"request_id": "r1"})
	if err != nil {
		h.t.Fatal(err)
	}
	return inv
}

func (h *harness) load(id document.ID) (document.ExpenseDocument, int64) {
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
	if first.Document.ID != again.Document.ID || !again.Replay || again.Upload == nil || first.Document.Status != document.StatusPendingUpload {
		t.Fatalf("replay returned %+v", again)
	}
	_, err := h.request.Execute(context.Background(), usecase.RequestUploadInput{Tenant: "acme", IdempotencyKey: "k1", Kind: document.KindReceipt,
		Size: int64(len(pdf)), SHA256: sum(pdf), MIME: "application/pdf"})
	if !errors.Is(err, port.ErrIdempotencyConflict) {
		t.Fatalf("different body: %v", err)
	}
	other, err := h.request.Execute(context.Background(), usecase.RequestUploadInput{Tenant: "globex", IdempotencyKey: "k1", Kind: document.KindInvoice,
		Size: int64(len(pdf)), SHA256: sum(pdf), MIME: "application/pdf"})
	if err != nil || other.Document.ID == first.Document.ID {
		t.Fatalf("keys must be scoped per tenant: %v", err)
	}
	for _, bad := range []usecase.RequestUploadInput{
		{Tenant: "acme", IdempotencyKey: "x", Kind: "bill", Size: 1, SHA256: sum(pdf), MIME: "application/pdf"},
		{Tenant: "acme", IdempotencyKey: "x", Kind: "invoice", Size: 1, SHA256: "nope", MIME: "application/pdf"},
		{Tenant: "acme", IdempotencyKey: "x", Kind: "invoice", Size: 1, SHA256: sum(pdf), MIME: "text/html"},
		{Tenant: "acme", IdempotencyKey: "x", Kind: "invoice", Size: 2 << 20, SHA256: sum(pdf), MIME: "application/pdf"},
		{Tenant: "acme", Kind: "invoice", Size: 1, SHA256: sum(pdf), MIME: "application/pdf"},
	} {
		if _, err := h.request.Execute(context.Background(), bad); !errors.Is(err, document.ErrInvalid) {
			t.Errorf("%+v accepted: %v", bad, err)
		}
	}
}

func TestConfirmVerifiesTheUpload(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	out := h.reserve("k", pdf)
	id := out.Document.ID
	if _, err := h.confirm.Execute(ctx, "acme", id, nil); !errors.Is(err, port.ErrUploadMissing) {
		t.Fatalf("missing upload: %v", err)
	}
	h.objects.upload(out.Document.Upload.Key, []byte("%PDF-tampered!!!"))
	if _, err := h.confirm.Execute(ctx, "acme", id, nil); !errors.Is(err, port.ErrUploadMismatch) {
		t.Fatalf("checksum mismatch: %v", err)
	}
	if inv, _ := h.load(id); inv.Status != document.StatusPendingUpload {
		t.Fatal("a checksum mismatch must keep the invoice open for a new upload")
	}
	h.objects.upload(out.Document.Upload.Key, pdf)
	inv, err := h.confirm.Execute(ctx, "acme", id, nil)
	if err != nil || inv.Status != document.StatusQueued || inv.Upload.VersionID != "v2" {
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
	h.objects.upload(out.Document.Upload.Key, png)
	inv, err := h.confirm.Execute(context.Background(), "acme", out.Document.ID, nil)
	if !errors.Is(err, usecase.ErrContentTypeMismatch) || inv.Status != document.StatusFailed || inv.FailureReason != "content_type_mismatch" {
		t.Fatalf("got %+v %v", inv, err)
	}
	if _, err := h.confirm.Execute(context.Background(), "acme", out.Document.ID, nil); !errors.Is(err, usecase.ErrContentTypeMismatch) {
		t.Fatalf("repeat: %v", err)
	}
	if got := h.published(); len(got) != 0 {
		t.Fatalf("rejected upload was queued: %+v", got)
	}
	r, _ := usecase.NewMonthlyReport(listing.Query{Totals: h.store}).Execute(context.Background(), "acme", "2026-11")
	if r.Failed != 1 {
		t.Fatalf("report %+v", r)
	}
}

func TestConfirmRequiresVersionedBucket(t *testing.T) {
	h := newHarness(t)
	h.objects.unversioned = true
	out := h.reserve("k", pdf)
	h.objects.upload(out.Document.Upload.Key, pdf)
	if _, err := h.confirm.Execute(context.Background(), "acme", out.Document.ID, nil); !errors.Is(err, port.ErrStorageMisconfig) {
		t.Fatalf("got %v", err)
	}
}

func TestListFillsPagesAcrossMonthsWithFilters(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	dates := []string{"2026-09-10", "2026-10-05", "2026-10-20", "2026-11-01", "2026-11-03", "2026-11-25"}
	for i, d := range dates {
		inv := h.queued([]byte(fmt.Sprint("%PDF- doc ", i)))
		inv.Status = document.StatusProcessed
		inv.Extraction = &document.Extraction{DocumentDate: d}
		inv.Classification = &document.Classification{Category: document.CategorySoftware}
		_, version := h.load(inv.ID)
		if _, err := h.store.ApplyOnce(ctx, inv, version, "test", inv.EventID, nil, port.TxRows{Listing: usecase.ListingFor(inv)}); err != nil {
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
	if _, err := h.list.Execute(ctx, "acme", port.ListFilter{From: "2026-10-01", To: "2026-11-30", Kind: document.KindReceipt}, "", 5); err != nil {
		t.Fatal(err)
	}
	page, _ := h.list.Execute(ctx, "acme", f, "", 1)
	if _, err := h.list.Execute(ctx, "acme", port.ListFilter{From: f.From, To: f.To, Category: document.CategoryFood}, page.Next, 1); !errors.Is(err, port.ErrInvalidCursor) {
		t.Fatalf("cursor reused with other filters: %v", err)
	}
	if _, err := h.list.Execute(ctx, "globex", f, page.Next, 1); !errors.Is(err, port.ErrInvalidCursor) {
		t.Fatalf("cursor reused by another tenant: %v", err)
	}
	empty, err := h.list.Execute(ctx, "acme", port.ListFilter{From: f.From, To: f.To, Category: document.CategoryFood}, "", 5)
	if err != nil || len(empty.Items) != 0 {
		t.Fatalf("category filter: %+v %v", empty, err)
	}
}
