package port

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/skolldire/invoice-intake/worker-lambda/internal/domain/document"
)

var (
	ErrNotFound          = errors.New("not found")
	ErrVersionConflict   = errors.New("concurrent modification")
	ErrEventConflict     = errors.New("event id reused with a different payload")
	ErrExtractionPending = errors.New("extraction still in progress")
	ErrExtractionFailed  = errors.New("extraction failed")
	ErrInvalidDocument   = errors.New("document cannot be read")
	ErrClassification    = errors.New("classifier returned no valid output")
)

type ThrottledError struct {
	RetryAfter time.Duration
	Cause      error
}

func (e *ThrottledError) Error() string {
	return fmt.Sprintf("throttled (retry after %s)", e.RetryAfter)
}
func (e *ThrottledError) Unwrap() error { return e.Cause }

type ListingRow struct {
	Month   document.Month
	Sort    string
	Summary document.Summary
}

type TxRows struct {
	Listing ListingRow
	Monthly *document.MonthlyDelta
}

type DocumentStore interface {
	Load(ctx context.Context, tenant document.TenantID, id document.ID) (document.ExpenseDocument, int64, error)

	ApplyOnce(ctx context.Context, inv document.ExpenseDocument, expected int64, consumer, eventID string, payload []byte, rows TxRows) (applied bool, err error)
}

type ObjectStore interface {
	PutArtifact(ctx context.Context, key string, v any) error
}

type ExtractionSource struct {
	Key, VersionID, Token string
}

type Extractor interface {
	Start(ctx context.Context, src ExtractionSource) (jobID string, err error)

	Collect(ctx context.Context, jobID string) (document.Extraction, error)
}

type ClassificationInput struct {
	Kind     document.Kind
	Vendor   string
	Currency string
	Total    *document.Money
	Items    []string
}

type Classifier interface {
	Classify(ctx context.Context, in ClassificationInput) (document.Classification, error)
}
