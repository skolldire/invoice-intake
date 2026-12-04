// Package invoice holds the Invoice aggregate: any expense document received for
// a tenant, either an invoice or a receipt. It depends only on the standard library.
package invoice

import (
	"errors"
	"fmt"
	"regexp"
	"time"
)

var (
	// ErrInvalid reports a value rejected by a domain rule.
	ErrInvalid = errors.New("invoice: invalid value")
	// ErrTransition reports a state change not allowed from the current status.
	ErrTransition = errors.New("invoice: invalid status transition")
)

// TenantID identifies the owner of an invoice.
type TenantID string

// ID identifies an invoice within its tenant.
type ID string

var (
	tenantPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	idPattern     = regexp.MustCompile(`^[a-z0-9]{8,64}$`)
)

// ParseTenantID validates a tenant identifier.
func ParseTenantID(s string) (TenantID, error) {
	if !tenantPattern.MatchString(s) {
		return "", fmt.Errorf("%w: tenant id", ErrInvalid)
	}
	return TenantID(s), nil
}

// ParseID validates an invoice identifier.
func ParseID(s string) (ID, error) {
	if !idPattern.MatchString(s) {
		return "", fmt.Errorf("%w: invoice id", ErrInvalid)
	}
	return ID(s), nil
}

// Kind distinguishes an invoice from a receipt.
type Kind string

const (
	KindInvoice Kind = "invoice"
	KindReceipt Kind = "receipt"
)

// ParseKind validates a document kind.
func ParseKind(s string) (Kind, error) {
	switch k := Kind(s); k {
	case KindInvoice, KindReceipt:
		return k, nil
	}
	return "", fmt.Errorf("%w: kind", ErrInvalid)
}

// Status is the processing state of an invoice.
type Status string

const (
	StatusPendingUpload Status = "pending_upload"
	StatusQueued        Status = "queued"
	StatusProcessing    Status = "processing"
	StatusProcessed     Status = "processed"
	StatusFailed        Status = "failed"
)

// Terminal reports whether no further transition is possible.
func (s Status) Terminal() bool { return s == StatusProcessed || s == StatusFailed }

// Upload describes the expected and, once confirmed, the stored document.
type Upload struct {
	Key       string `json:"key"`
	MIME      string `json:"mime"`
	Size      int64  `json:"size"`
	SHA256    string `json:"sha256"`
	VersionID string `json:"version_id,omitempty"`
	ETag      string `json:"etag,omitempty"`
}

// Invoice is the aggregate root.
type Invoice struct {
	TenantID       TenantID        `json:"tenant_id"`
	ID             ID              `json:"id"`
	Kind           Kind            `json:"kind"`
	Status         Status          `json:"status"`
	Upload         Upload          `json:"upload"`
	EventID        string          `json:"event_id,omitempty"`
	JobID          string          `json:"job_id,omitempty"`
	Extraction     *Extraction     `json:"extraction,omitempty"`
	Classification *Classification `json:"classification,omitempty"`
	Anomalies      []Anomaly       `json:"anomalies,omitempty"`
	FailureReason  string          `json:"failure_reason,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	QueuedAt       time.Time       `json:"queued_at,omitzero"`
	ProcessingAt   time.Time       `json:"processing_at,omitzero"`
	CompletedAt    time.Time       `json:"completed_at,omitzero"`
}

// New reserves an invoice that waits for its document upload.
func New(tenant TenantID, id ID, kind Kind, upload Upload, now time.Time) (Invoice, error) {
	if tenant == "" || id == "" || kind == "" || upload.Key == "" || upload.Size <= 0 || upload.SHA256 == "" || upload.MIME == "" {
		return Invoice{}, fmt.Errorf("%w: incomplete reservation", ErrInvalid)
	}
	return Invoice{TenantID: tenant, ID: id, Kind: kind, Status: StatusPendingUpload, Upload: upload, CreatedAt: now.UTC()}, nil
}

// Queue records the verified object version and the event that announces it.
func (i *Invoice) Queue(versionID, etag, eventID string, now time.Time) error {
	if i.Status != StatusPendingUpload {
		return fmt.Errorf("%w: %s to %s", ErrTransition, i.Status, StatusQueued)
	}
	if versionID == "" || eventID == "" {
		return fmt.Errorf("%w: version and event are required", ErrInvalid)
	}
	i.Status, i.Upload.VersionID, i.Upload.ETag, i.EventID, i.QueuedAt = StatusQueued, versionID, etag, eventID, now.UTC()
	return nil
}

// StartProcessing records the extraction job that is now running.
func (i *Invoice) StartProcessing(jobID string, now time.Time) error {
	if i.Status != StatusQueued {
		return fmt.Errorf("%w: %s to %s", ErrTransition, i.Status, StatusProcessing)
	}
	if jobID == "" {
		return fmt.Errorf("%w: job id", ErrInvalid)
	}
	i.Status, i.JobID, i.ProcessingAt = StatusProcessing, jobID, now.UTC()
	return nil
}

// Complete stores the bounded extraction and classification and derives anomalies.
func (i *Invoice) Complete(ext Extraction, cls Classification, now time.Time) error {
	if i.Status != StatusProcessing {
		return fmt.Errorf("%w: %s to %s", ErrTransition, i.Status, StatusProcessed)
	}
	if err := cls.Validate(); err != nil {
		return err
	}
	ext = ext.Bounded()
	i.Status, i.Extraction, i.Classification, i.CompletedAt = StatusProcessed, &ext, &cls, now.UTC()
	i.Anomalies = mergeAnomalies(DetectAnomalies(ext, now), cls.Anomalies)
	return nil
}

// Fail ends the invoice with a short, non-sensitive reason code. A pending
// upload fails when the stored bytes are not the declared document type.
func (i *Invoice) Fail(reason string, now time.Time) error {
	if i.Status.Terminal() {
		return fmt.Errorf("%w: %s to %s", ErrTransition, i.Status, StatusFailed)
	}
	i.Status, i.FailureReason, i.CompletedAt = StatusFailed, truncate(reason, 64), now.UTC()
	return nil
}

// Date is the date used for listing and reporting, and where it came from:
// the document date when extracted, otherwise the upload date.
func (i Invoice) Date() (date string, source string) {
	if i.Extraction != nil && i.Extraction.DocumentDate != "" {
		return i.Extraction.DocumentDate, "document"
	}
	return i.CreatedAt.UTC().Format(time.DateOnly), "upload"
}

// Summary is the listing view of an invoice.
type Summary struct {
	ID         ID       `json:"id"`
	Kind       Kind     `json:"kind"`
	Status     Status   `json:"status"`
	Date       string   `json:"date"`
	DateSource string   `json:"date_source"`
	Vendor     string   `json:"vendor,omitempty"`
	Category   Category `json:"category,omitempty"`
	Total      *Money   `json:"total,omitempty"`
}

// Summarize derives the listing view.
func (i Invoice) Summarize() Summary {
	s := Summary{ID: i.ID, Kind: i.Kind, Status: i.Status}
	s.Date, s.DateSource = i.Date()
	if i.Extraction != nil {
		s.Vendor, s.Total = i.Extraction.Vendor, i.Extraction.Total
	}
	if i.Classification != nil {
		s.Category = i.Classification.Category
		if i.Classification.VendorNormalized != "" {
			s.Vendor = i.Classification.VendorNormalized
		}
	}
	return s
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	r := []rune(s)
	for len(string(r)) > n {
		r = r[:len(r)-1]
	}
	return string(r)
}
