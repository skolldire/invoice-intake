package http_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	httpadapter "github.com/skolldire/invoice-intake/internal/adapter/http"
	"github.com/skolldire/invoice-intake/internal/adapter/listing"
	"github.com/skolldire/invoice-intake/internal/adapter/memory"
	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/application/usecase"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

var now = time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

type objects struct{}

func (objects) PresignUpload(_ context.Context, key string, _ int64, _ string, ttl time.Duration) (port.PresignedUpload, error) {
	return port.PresignedUpload{URL: "https://s3.test/" + key, Method: "PUT", ExpiresAt: now.Add(ttl)}, nil
}
func (objects) Confirm(context.Context, string, int64, string) (port.ConfirmedObject, error) {
	return port.ConfirmedObject{}, port.ErrUploadMissing
}
func (objects) Head(context.Context, string, string, int64) ([]byte, error) { return nil, nil }
func (objects) PutArtifact(context.Context, string, any) error              { return nil }

func server(t *testing.T) http.Handler {
	t.Helper()
	store := memory.New()
	q := listing.Query{Walker: listing.Walker{Pager: store, MaxReads: 3}, Totals: store}
	clock := func() time.Time { return now }
	uc := httpadapter.UseCases{
		Request: usecase.NewRequestUpload(store, objects{}, usecase.UploadConfig{MaxBytes: 1 << 20, URLTTL: time.Minute}, clock, func() invoice.ID { return "abcdef0123456789" }),
		Confirm: usecase.NewConfirmUpload(store, objects{}, clock),
		Get:     usecase.NewGetInvoice(store), List: usecase.NewListInvoices(q), Report: usecase.NewMonthlyReport(q),
	}
	h, err := httpadapter.NewHandler(uc, httpadapter.Config{AllowedHosts: []string{"example.com"}, RequestTimeout: time.Second, MaxBodyBytes: 512, DefaultDays: 31}, clock, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func do(h http.Handler, method, path, tenant, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "http://example.com"+path, strings.NewReader(body))
	if tenant != "" {
		r.Header.Set("X-Tenant-ID", tenant)
	}
	r.Header.Set("Idempotency-Key", "k1")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestRoutesAndProblems(t *testing.T) {
	h := server(t)
	valid := `{"kind":"receipt","size":10,"sha256":"47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=","mime":"image/jpeg"}`
	cases := []struct {
		method, path, tenant, body string
		status                     int
		code                       string
	}{
		{"POST", "/v1/invoices", "", valid, 401, "tenant_required"},
		{"POST", "/v1/invoices", "Bad Tenant", valid, 401, "tenant_required"},
		{"POST", "/v1/invoices", "acme", valid, 201, ""},
		{"POST", "/v1/invoices", "acme", valid, 200, ""},
		{"POST", "/v1/invoices", "acme", strings.Replace(valid, "receipt", "invoice", 1), 409, "idempotency_conflict"},
		{"POST", "/v1/invoices", "acme", `{"kind":"receipt","extra":1}`, 400, "invalid_request"},
		// A declared oversized Content-Length is rejected by router/middleware.LimitBody
		// before routing, as plain text; see TestStreamedBodyLimit for the handler path.
		{"POST", "/v1/invoices", "acme", strings.Repeat("x", 600), 413, ""},
		{"POST", "/v1/invoices/abcdef0123456789/confirm", "acme", "", 409, "upload_missing"},
		{"GET", "/v1/invoices/abcdef0123456789", "acme", "", 200, ""},
		{"GET", "/v1/invoices/abcdef0123456789", "globex", "", 404, "not_found"},
		{"GET", "/v1/invoices?from=2026-11-01&to=2026-11-30&cursor=bogus", "acme", "", 400, "invalid_cursor"},
		{"GET", "/v1/invoices?category=groceries", "acme", "", 400, "invalid_request"},
		{"GET", "/v1/invoices", "acme", "", 200, ""},
		{"GET", "/v1/reports/monthly?month=2026-11", "acme", "", 200, ""},
		{"GET", "/v1/reports/monthly?month=11-2026", "acme", "", 400, "invalid_request"},
	}
	for _, c := range cases {
		w := do(h, c.method, c.path, c.tenant, c.body)
		var body struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal(w.Body.Bytes(), &body)
		if w.Code != c.status || body.Code != c.code {
			t.Errorf("%s %s (%s): got %d %q, want %d %q: %s", c.method, c.path, c.tenant, w.Code, body.Code, c.status, c.code, w.Body.String())
		}
		if c.code != "" && c.status != 413 && !strings.Contains(w.Header().Get("Content-Type"), "problem+json") {
			t.Errorf("%s %s: content type %q", c.method, c.path, w.Header().Get("Content-Type"))
		}
		if w.Header().Get("X-Request-ID") == "" {
			t.Errorf("%s %s: missing request id", c.method, c.path)
		}
	}
}

func TestStreamedBodyLimit(t *testing.T) {
	r := httptest.NewRequest("POST", "http://example.com/v1/invoices", strings.NewReader(`{"kind":"`+strings.Repeat("x", 600)+`"}`))
	r.ContentLength = -1 // chunked: the limit trips while the handler reads
	r.Header.Set("X-Tenant-ID", "acme")
	r.Header.Set("Idempotency-Key", "k")
	w := httptest.NewRecorder()
	server(t).ServeHTTP(w, r)
	if w.Code != 413 || !strings.Contains(w.Body.String(), "body_too_large") || !strings.Contains(w.Header().Get("Content-Type"), "problem+json") {
		t.Fatalf("got %d %s %s", w.Code, w.Header().Get("Content-Type"), w.Body.String())
	}
}
