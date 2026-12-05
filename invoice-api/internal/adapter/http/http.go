package http

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/skolldire/go-engine/router"
	rerrors "github.com/skolldire/go-engine/router/errors"
	"github.com/skolldire/go-engine/router/middleware"
	"github.com/skolldire/invoice-intake/invoice-api/internal/application/port"
	"github.com/skolldire/invoice-intake/invoice-api/internal/application/usecase"
	"github.com/skolldire/invoice-intake/invoice-api/internal/domain/document"
)

type UseCases struct {
	Request *usecase.RequestUpload
	Confirm *usecase.ConfirmUpload
	Get     *usecase.GetDocument
	List    *usecase.ListDocuments
	Report  *usecase.MonthlyReport
}

type Config struct {
	AllowedHosts   []string      `mapstructure:"allowed_hosts"`
	RequestTimeout time.Duration `mapstructure:"request_timeout"`
	MaxBodyBytes   int64         `mapstructure:"max_body_bytes"`
	DefaultDays    int           `mapstructure:"default_days"`
}

type api struct {
	uc       UseCases
	problems *rerrors.Responder
	cfg      Config
	now      func() time.Time
	log      *slog.Logger
}

func NewHandler(uc UseCases, cfg Config, now func() time.Time, log *slog.Logger) (http.Handler, error) {
	problems, err := rerrors.NewResponder(rerrors.Config{IncludeRequestID: true, MaxDetailsBytes: 512},
		rerrors.Dependencies{Classify: classify, RequestID: func(ctx context.Context) string { id, _ := middleware.RequestIDFrom(ctx); return id }})
	if err != nil {
		return nil, err
	}
	a := &api{uc, problems, cfg, now, log}
	mux, err := router.New(router.Config{AllowedHosts: cfg.AllowedHosts})
	if err != nil {
		return nil, err
	}
	requestID, err := middleware.RequestID(middleware.RequestIDConfig{})
	if err != nil {
		return nil, err
	}
	rec, err := middleware.Recover(func(w http.ResponseWriter, r *http.Request, _ any) {
		log.ErrorContext(r.Context(), "handler panic", "path", r.URL.Path)
		a.fail(w, r, errors.New("panic"))
	})
	if err != nil {
		return nil, err
	}
	timeout, err := middleware.Timeout(cfg.RequestTimeout)
	if err != nil {
		return nil, err
	}
	limit, err := middleware.LimitBody(cfg.MaxBodyBytes)
	if err != nil {
		return nil, err
	}
	if err := mux.Use(requestID, rec, timeout, limit); err != nil {
		return nil, err
	}
	routes := []struct {
		method, pattern string
		h               func(http.ResponseWriter, *http.Request, document.TenantID) (int, any, error)
	}{
		{"POST", "/v1/invoices", a.request},
		{"POST", "/v1/invoices/{id}/confirm", a.confirm},
		{"GET", "/v1/invoices/{id}", a.get},
		{"GET", "/v1/invoices", a.list},
		{"POST", "/v1/expense-documents", a.request},
		{"POST", "/v1/expense-documents/{id}/confirm", a.confirm},
		{"GET", "/v1/expense-documents/{id}", a.get},
		{"GET", "/v1/expense-documents", a.list},
		{"GET", "/v1/reports/monthly", a.report},
	}
	for _, r := range routes {
		if err := mux.Handle(r.method, "", r.pattern, a.tenant(r.h)); err != nil {
			return nil, err
		}
	}
	return mux, mux.Freeze()
}

func (a *api) tenant(h func(http.ResponseWriter, *http.Request, document.TenantID) (int, any, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t, err := document.ParseTenantID(r.Header.Get("X-Tenant-ID"))
		if err != nil {
			a.fail(w, r, errTenant)
			return
		}
		status, body, err := h(w, r, t)
		if err != nil {
			a.fail(w, r, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(body)
	})
}

var errTenant = errors.New("missing or invalid X-Tenant-ID")

type requestBody struct {
	Kind   string `json:"kind"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
	MIME   string `json:"mime"`
}

type uploadResponse struct {
	Invoice document.ExpenseDocument `json:"invoice"`
	Upload  *port.PresignedUpload    `json:"upload,omitempty"`
}

func (a *api) request(_ http.ResponseWriter, r *http.Request, t document.TenantID) (int, any, error) {
	var b requestBody
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&b); err != nil {
		return 0, nil, errors.Join(document.ErrInvalid, err)
	}
	documentContract := r.URL.Path == "/v1/expense-documents"
	out, err := a.uc.Request.Execute(r.Context(), usecase.RequestUploadInput{Tenant: t, IdempotencyKey: r.Header.Get("Idempotency-Key"),
		Kind: document.Kind(b.Kind), Size: b.Size, SHA256: b.SHA256, MIME: b.MIME, DocumentContract: documentContract})
	if err != nil {
		return 0, nil, err
	}
	status := http.StatusCreated
	if out.Replay {
		status = http.StatusOK
	}
	if documentContract {
		return status, struct {
			Document document.ExpenseDocument `json:"document"`
			Upload   *port.PresignedUpload    `json:"upload,omitempty"`
		}{out.Document, out.Upload}, nil
	}
	return status, uploadResponse{out.Document, out.Upload}, nil
}

func (a *api) confirm(_ http.ResponseWriter, r *http.Request, t document.TenantID) (int, any, error) {
	id, err := document.ParseID(r.PathValue("id"))
	if err != nil {
		return 0, nil, port.ErrNotFound
	}
	rid, _ := middleware.RequestIDFrom(r.Context())
	headers := map[string]string{"request_id": rid}
	for _, key := range []string{"traceparent", "tracestate"} {
		if value := r.Header.Get(key); value != "" && len(value) <= 512 {
			headers[key] = value
		}
	}
	inv, err := a.uc.Confirm.Execute(r.Context(), t, id, headers)
	if err != nil {
		return 0, nil, err
	}
	return http.StatusOK, inv, nil
}

func (a *api) get(_ http.ResponseWriter, r *http.Request, t document.TenantID) (int, any, error) {
	id, err := document.ParseID(r.PathValue("id"))
	if err != nil {
		return 0, nil, port.ErrNotFound
	}
	inv, err := a.uc.Get.Execute(r.Context(), t, id)
	return http.StatusOK, inv, err
}

type listResponse struct {
	Items []document.Summary `json:"items"`
	Next  string             `json:"next_cursor,omitempty"`
}

func (a *api) list(_ http.ResponseWriter, r *http.Request, t document.TenantID) (int, any, error) {
	q := r.URL.Query()
	today := a.now().UTC()
	f := port.ListFilter{From: q.Get("from"), To: q.Get("to"), Category: document.Category(q.Get("category")), Kind: document.Kind(q.Get("kind"))}
	if f.To == "" {
		f.To = today.Format(time.DateOnly)
	}
	if f.From == "" {
		f.From = today.AddDate(0, 0, -a.cfg.DefaultDays).Format(time.DateOnly)
	}
	limit := 25
	if s := q.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil {
			return 0, nil, errors.Join(document.ErrInvalid, err)
		}
		limit = n
	}
	page, err := a.uc.List.Execute(r.Context(), t, f, q.Get("cursor"), limit)
	return http.StatusOK, listResponse{page.Items, page.Next}, err
}

func (a *api) report(_ http.ResponseWriter, r *http.Request, t document.TenantID) (int, any, error) {
	month, err := document.ParseMonth(r.URL.Query().Get("month"))
	if err != nil {
		return 0, nil, err
	}
	rep, err := a.uc.Report.Execute(r.Context(), t, month)
	return http.StatusOK, rep, err
}

func (a *api) fail(w http.ResponseWriter, r *http.Request, err error) {
	if p := classify(err); p.Status >= 500 {
		a.log.ErrorContext(r.Context(), "request failed", "path", r.Pattern, "error", err)
	}
	if werr := a.problems.Write(r.Context(), w, err); werr != nil {
		a.log.ErrorContext(r.Context(), "problem response failed", "error", werr)
	}
}

func classify(err error) rerrors.Problem {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return rerrors.Problem{Status: 413, Code: "body_too_large", Title: "The request body is too large"}
	}
	for _, c := range []struct {
		target error
		p      rerrors.Problem
	}{
		{errTenant, rerrors.Problem{Status: 401, Code: "tenant_required", Title: "A valid X-Tenant-ID header is required"}},
		{usecase.ErrContentTypeMismatch, rerrors.Problem{Status: 422, Code: "content_type_mismatch", Title: "The uploaded bytes are not the declared document type; the invoice was marked failed"}},
		{port.ErrUploadMismatch, rerrors.Problem{Status: 422, Code: "upload_mismatch", Title: "The uploaded object does not match the declared size or SHA-256; upload it again"}},
		{port.ErrUploadMissing, rerrors.Problem{Status: 409, Code: "upload_missing", Title: "No uploaded object was found for this invoice"}},
		{port.ErrIdempotencyConflict, rerrors.Problem{Status: 409, Code: "idempotency_conflict", Title: "The Idempotency-Key was already used with a different request"}},
		{port.ErrVersionConflict, rerrors.Problem{Status: 409, Code: "conflict", Title: "The invoice changed concurrently; retry"}},
		{port.ErrNotFound, rerrors.Problem{Status: 404, Code: "not_found", Title: "Invoice not found"}},
		{port.ErrInvalidCursor, rerrors.Problem{Status: 400, Code: "invalid_cursor", Title: "The cursor does not belong to this query"}},
		{document.ErrInvalid, rerrors.Problem{Status: 400, Code: "invalid_request", Title: "The request is invalid"}},
		{port.ErrStorageMisconfig, rerrors.Problem{Status: 503, Code: "storage_misconfigured", Title: "Document storage is not versioned"}},
	} {
		if errors.Is(err, c.target) {
			if c.target == document.ErrInvalid {
				c.p.Details = err.Error()
			}
			return c.p
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return rerrors.Problem{Status: 504, Code: "timeout", Title: "The request timed out"}
	}
	return rerrors.Problem{Status: 500, Code: "internal", Title: "Internal error"}
}
