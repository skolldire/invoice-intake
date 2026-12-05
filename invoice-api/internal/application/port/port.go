package port

import (
	"context"
	"errors"
	"time"

	"github.com/skolldire/invoice-intake/invoice-api/internal/domain/document"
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
)

type Idempotency struct {
	KeyHash     string
	RequestHash string
}

type DocumentReservations interface {
	Reserve(ctx context.Context, inv document.ExpenseDocument, idem Idempotency) (stored document.ExpenseDocument, replay bool, err error)
}

type ListingRow struct {
	Month   document.Month
	Sort    string
	Summary document.Summary
}

type TxRows struct {
	Listing ListingRow

	Signal bool

	Monthly *document.MonthlyDelta
}

type DocumentStore interface {
	Load(ctx context.Context, tenant document.TenantID, id document.ID) (document.ExpenseDocument, int64, error)

	StageQueued(ctx context.Context, inv document.ExpenseDocument, expected int64, headers map[string]string, rows TxRows) error

	ApplyOnce(ctx context.Context, inv document.ExpenseDocument, expected int64, consumer, eventID string, payload []byte, rows TxRows) (applied bool, err error)
}

type ListFilter struct {
	From, To string
	Category document.Category
	Kind     document.Kind
}

type ListPage struct {
	Items []document.Summary
	Next  string
}

type DocumentQuery interface {
	List(ctx context.Context, tenant document.TenantID, f ListFilter, cursor string, limit int) (ListPage, error)
	MonthlyTotals(ctx context.Context, tenant document.TenantID, month document.Month) ([]document.MonthlyDelta, error)
}

type PresignedUpload struct {
	URL       string              `json:"url"`
	Method    string              `json:"method"`
	Headers   map[string][]string `json:"headers"`
	ExpiresAt time.Time           `json:"expires_at"`
}

type ConfirmedObject struct {
	VersionID, ETag, ContentType string
}

type ObjectStore interface {
	PresignUpload(ctx context.Context, key string, size int64, sha256, contentType string, ttl time.Duration) (PresignedUpload, error)
	Confirm(ctx context.Context, key string, size int64, sha256 string) (ConfirmedObject, error)

	Head(ctx context.Context, key, versionID string, n int64) ([]byte, error)
}
