// Package port declares what the use cases need from storage, extraction,
// classification and persistence. Adapters implement these interfaces.
package port

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

var (
	ErrNotFound            = errors.New("not found")
	ErrIdempotencyConflict = errors.New("idempotency key reused with a different request")
	ErrVersionConflict     = errors.New("concurrent modification")
	ErrEventConflict       = errors.New("event id reused with a different payload")
	ErrUploadMissing       = errors.New("uploaded object not found")
	ErrUploadMismatch      = errors.New("uploaded object does not match the declared size or checksum")
	ErrStorageMisconfig    = errors.New("object storage is not versioned")
	ErrInvalidCursor       = errors.New("invalid cursor")
	ErrExtractionPending   = errors.New("extraction still in progress")
	ErrExtractionFailed    = errors.New("extraction failed")
	ErrInvalidDocument     = errors.New("document cannot be read")
	ErrClassification      = errors.New("classifier returned no valid output")
	// ErrAwaitingEngine marks an operation that needs a go-engine release not yet published.
	ErrAwaitingEngine = errors.New("requires an unreleased go-engine capability")
)

// ThrottledError is a provider rate limit with an optional retry hint.
type ThrottledError struct {
	RetryAfter time.Duration
	Cause      error
}

func (e *ThrottledError) Error() string {
	return fmt.Sprintf("throttled (retry after %s)", e.RetryAfter)
}
func (e *ThrottledError) Unwrap() error { return e.Cause }

// Idempotency binds a client key to the request it first described.
type Idempotency struct {
	KeyHash     string
	RequestHash string
}

// InvoiceReservations creates the initial pending_upload state, the idempotency
// record and the enumerable registry entry in one atomic write. The registry
// entry lets the relay find the invoice even if a dispatch signal is lost.
type InvoiceReservations interface {
	// Reserve returns the original invoice and replay=true when the key was
	// already used for the same request, and ErrIdempotencyConflict otherwise.
	Reserve(ctx context.Context, inv invoice.Invoice, idem Idempotency) (stored invoice.Invoice, replay bool, err error)
}

// ListingRow is the read-model row of one invoice, keyed by tenant and month.
type ListingRow struct {
	Month   invoice.Month
	Sort    string // date#id; listings are ordered by it, newest first
	Summary invoice.Summary
}

// TxRows are rows written in the same transaction as a state change.
type TxRows struct {
	Listing ListingRow
	// Signal asks the relay to dispatch this invoice's outbox promptly.
	Signal bool
	// Monthly is only allowed with ApplyOnce, so totals change exactly once per event.
	Monthly *invoice.MonthlyDelta
}

// InvoiceStore is the authoritative, strongly consistent invoice state.
type InvoiceStore interface {
	Load(ctx context.Context, tenant invoice.TenantID, id invoice.ID) (invoice.Invoice, int64, error)
	// StageQueued commits the queued state, its invoice.queued outbox event and rows atomically.
	StageQueued(ctx context.Context, inv invoice.Invoice, expected int64, headers map[string]string, rows TxRows) error
	// ApplyOnce commits a state change at most once per (consumer, event ID).
	// A replay with the same payload returns false; a different payload returns ErrEventConflict.
	ApplyOnce(ctx context.Context, inv invoice.Invoice, expected int64, consumer, eventID string, payload []byte, rows TxRows) (applied bool, err error)
}

// ListFilter narrows a listing. Dates are YYYY-MM-DD and inclusive.
type ListFilter struct {
	From, To string
	Category invoice.Category
	Kind     invoice.Kind
}

// ListPage is one page of summaries and the cursor for the next one.
type ListPage struct {
	Items []invoice.Summary
	Next  string
}

// InvoiceQuery reads the listing rows and the monthly totals.
type InvoiceQuery interface {
	List(ctx context.Context, tenant invoice.TenantID, f ListFilter, cursor string, limit int) (ListPage, error)
	MonthlyTotals(ctx context.Context, tenant invoice.TenantID, month invoice.Month) ([]invoice.MonthlyDelta, error)
}

// PresignedUpload is a direct upload URL and the headers the client must send.
type PresignedUpload struct {
	URL       string              `json:"url"`
	Method    string              `json:"method"`
	Headers   map[string][]string `json:"headers"`
	ExpiresAt time.Time           `json:"expires_at"`
}

// ConfirmedObject is the stored object version that passed verification.
type ConfirmedObject struct {
	VersionID, ETag string
}

// ObjectStore holds uploaded documents and processing artifacts.
type ObjectStore interface {
	PresignUpload(ctx context.Context, key string, size int64, sha256 string, ttl time.Duration) (PresignedUpload, error)
	Confirm(ctx context.Context, key string, size int64, sha256 string) (ConfirmedObject, error)
	// Head reads the first n bytes of an exact object version.
	Head(ctx context.Context, key, versionID string, n int64) ([]byte, error)
	PutArtifact(ctx context.Context, key string, v any) error
}

// ExtractionSource is an exact object version and a stable idempotency token.
type ExtractionSource struct {
	Key, VersionID, Token string
}

// Extractor runs asynchronous document extraction.
type Extractor interface {
	Start(ctx context.Context, src ExtractionSource) (jobID string, err error)
	// Collect returns the complete extraction, ErrExtractionPending while the
	// job runs, or ErrExtractionFailed when it ended without usable data.
	Collect(ctx context.Context, jobID string) (invoice.Extraction, error)
}

// ClassificationInput is the minimum data sent to the model. It never
// includes tax IDs, document numbers or the raw document.
type ClassificationInput struct {
	Kind     invoice.Kind
	Vendor   string
	Currency string
	Total    *invoice.Money
	Items    []string
}

// Classifier assigns a category and a normalized vendor name.
type Classifier interface {
	Classify(ctx context.Context, in ClassificationInput) (invoice.Classification, error)
}
