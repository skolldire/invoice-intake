package document

import (
	"errors"
	"fmt"
	"regexp"
	"time"
)

var (
	ErrInvalid = errors.New("invoice: invalid value")

	ErrTransition = errors.New("invoice: invalid status transition")
)

type TenantID string

type ID string

var (
	tenantPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	idPattern     = regexp.MustCompile(`^[a-z0-9]{8,64}$`)
)

func ParseTenantID(s string) (TenantID, error) {
	if !tenantPattern.MatchString(s) {
		return "", fmt.Errorf("%w: tenant id", ErrInvalid)
	}
	return TenantID(s), nil
}

func ParseID(s string) (ID, error) {
	if !idPattern.MatchString(s) {
		return "", fmt.Errorf("%w: invoice id", ErrInvalid)
	}
	return ID(s), nil
}

type Kind string

const (
	KindInvoice Kind = "invoice"
	KindReceipt Kind = "receipt"
)

func ParseKind(s string) (Kind, error) {
	switch k := Kind(s); k {
	case KindInvoice, KindReceipt:
		return k, nil
	}
	return "", fmt.Errorf("%w: kind", ErrInvalid)
}

type Status string

const (
	StatusPendingUpload Status = "pending_upload"
	StatusQueued        Status = "queued"
	StatusProcessing    Status = "processing"
	StatusProcessed     Status = "processed"
	StatusFailed        Status = "failed"
)

func (s Status) Terminal() bool { return s == StatusProcessed || s == StatusFailed }

type Upload struct {
	Key       string `json:"key"`
	MIME      string `json:"mime"`
	Size      int64  `json:"size"`
	SHA256    string `json:"sha256"`
	VersionID string `json:"version_id,omitempty"`
	ETag      string `json:"etag,omitempty"`
}

type ExpenseDocument struct {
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

func New(tenant TenantID, id ID, kind Kind, upload Upload, now time.Time) (ExpenseDocument, error) {
	if tenant == "" || id == "" || kind == "" || upload.Key == "" || upload.Size <= 0 || upload.SHA256 == "" || upload.MIME == "" {
		return ExpenseDocument{}, fmt.Errorf("%w: incomplete reservation", ErrInvalid)
	}
	return ExpenseDocument{TenantID: tenant, ID: id, Kind: kind, Status: StatusPendingUpload, Upload: upload, CreatedAt: now.UTC()}, nil
}

func (i *ExpenseDocument) Queue(versionID, etag, eventID string, now time.Time) error {
	if i.Status != StatusPendingUpload {
		return fmt.Errorf("%w: %s to %s", ErrTransition, i.Status, StatusQueued)
	}
	if versionID == "" || eventID == "" {
		return fmt.Errorf("%w: version and event are required", ErrInvalid)
	}
	i.Status, i.Upload.VersionID, i.Upload.ETag, i.EventID, i.QueuedAt = StatusQueued, versionID, etag, eventID, now.UTC()
	return nil
}

func (i *ExpenseDocument) StartProcessing(jobID string, now time.Time) error {
	if i.Status != StatusQueued {
		return fmt.Errorf("%w: %s to %s", ErrTransition, i.Status, StatusProcessing)
	}
	if jobID == "" {
		return fmt.Errorf("%w: job id", ErrInvalid)
	}
	i.Status, i.JobID, i.ProcessingAt = StatusProcessing, jobID, now.UTC()
	return nil
}

func (i *ExpenseDocument) Complete(ext Extraction, cls Classification, now time.Time) error {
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

func (i *ExpenseDocument) Fail(reason string, now time.Time) error {
	if i.Status.Terminal() {
		return fmt.Errorf("%w: %s to %s", ErrTransition, i.Status, StatusFailed)
	}
	i.Status, i.FailureReason, i.CompletedAt = StatusFailed, truncate(reason, 64), now.UTC()
	return nil
}

func (i ExpenseDocument) Date() (date string, source string) {
	if i.Extraction != nil && i.Extraction.DocumentDate != "" {
		return i.Extraction.DocumentDate, "document"
	}
	return i.CreatedAt.UTC().Format(time.DateOnly), "upload"
}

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

func (i ExpenseDocument) Summarize() Summary {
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
