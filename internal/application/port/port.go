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

	ErrAwaitingEngine = errors.New("requires an unreleased go-engine capability")
)

type ThrottledError struct {
	RetryAfter time.Duration
	Cause      error
}

func (e *ThrottledError) Error() string {
	return fmt.Sprintf("throttled (retry after %s)", e.RetryAfter)
}
func (e *ThrottledError) Unwrap() error { return e.Cause }

type Idempotency struct {
	KeyHash     string
	RequestHash string
}

type InvoiceReservations interface {
	Reserve(ctx context.Context, inv invoice.Invoice, idem Idempotency) (stored invoice.Invoice, replay bool, err error)
}

type ListingRow struct {
	Month   invoice.Month
	Sort    string
	Summary invoice.Summary
}

type TxRows struct {
	Listing ListingRow

	Signal bool

	Monthly *invoice.MonthlyDelta
}

type InvoiceStore interface {
	Load(ctx context.Context, tenant invoice.TenantID, id invoice.ID) (invoice.Invoice, int64, error)

	StageQueued(ctx context.Context, inv invoice.Invoice, expected int64, headers map[string]string, rows TxRows) error

	ApplyOnce(ctx context.Context, inv invoice.Invoice, expected int64, consumer, eventID string, payload []byte, rows TxRows) (applied bool, err error)
}

type ListFilter struct {
	From, To string
	Category invoice.Category
	Kind     invoice.Kind
}

type ListPage struct {
	Items []invoice.Summary
	Next  string
}

type InvoiceQuery interface {
	List(ctx context.Context, tenant invoice.TenantID, f ListFilter, cursor string, limit int) (ListPage, error)
	MonthlyTotals(ctx context.Context, tenant invoice.TenantID, month invoice.Month) ([]invoice.MonthlyDelta, error)
}

type PresignedUpload struct {
	URL       string              `json:"url"`
	Method    string              `json:"method"`
	Headers   map[string][]string `json:"headers"`
	ExpiresAt time.Time           `json:"expires_at"`
}

type ConfirmedObject struct {
	VersionID, ETag string
}

type ObjectStore interface {
	PresignUpload(ctx context.Context, key string, size int64, sha256 string, ttl time.Duration) (PresignedUpload, error)
	Confirm(ctx context.Context, key string, size int64, sha256 string) (ConfirmedObject, error)

	Head(ctx context.Context, key, versionID string, n int64) ([]byte, error)
	PutArtifact(ctx context.Context, key string, v any) error
}

type ExtractionSource struct {
	Key, VersionID, Token string
}

type Extractor interface {
	Start(ctx context.Context, src ExtractionSource) (jobID string, err error)

	Collect(ctx context.Context, jobID string) (invoice.Extraction, error)
}

type ClassificationInput struct {
	Kind     invoice.Kind
	Vendor   string
	Currency string
	Total    *invoice.Money
	Items    []string
}

type Classifier interface {
	Classify(ctx context.Context, in ClassificationInput) (invoice.Classification, error)
}
