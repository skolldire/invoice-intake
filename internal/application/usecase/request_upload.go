// Package usecase implements the application operations of invoice-intake.
package usecase

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

// magic is the leading signature of each accepted document type.
var magic = map[string]string{
	"application/pdf": "%PDF-",
	"image/png":       "\x89PNG\r\n\x1a\n",
	"image/jpeg":      "\xff\xd8\xff",
}

// DocumentKey is the S3 key of an uploaded document.
func DocumentKey(t invoice.TenantID, id invoice.ID) string {
	return fmt.Sprintf("tenants/%s/invoices/%s/document", t, id)
}

// ArtifactKey is the S3 key of the full extraction.
func ArtifactKey(t invoice.TenantID, id invoice.ID) string {
	return fmt.Sprintf("tenants/%s/invoices/%s/extraction.json", t, id)
}

// UploadConfig bounds what a client may upload.
type UploadConfig struct {
	MaxBytes int64
	URLTTL   time.Duration
}

// RequestUploadInput is a reservation request.
type RequestUploadInput struct {
	Tenant         invoice.TenantID
	IdempotencyKey string
	Kind           invoice.Kind
	Size           int64
	SHA256         string // padded standard base64 of the raw digest
	MIME           string
}

// RequestUploadOutput carries the reserved invoice and, while it still awaits
// its document, a freshly signed upload.
type RequestUploadOutput struct {
	Invoice invoice.Invoice
	Upload  *port.PresignedUpload
	Replay  bool
}

// RequestUpload reserves an invoice and signs a direct upload.
type RequestUpload struct {
	repo  port.InvoiceReservations
	store port.ObjectStore
	cfg   UploadConfig
	now   func() time.Time
	newID func() invoice.ID
}

// NewRequestUpload wires the use case.
func NewRequestUpload(repo port.InvoiceReservations, store port.ObjectStore, cfg UploadConfig, now func() time.Time, newID func() invoice.ID) *RequestUpload {
	return &RequestUpload{repo, store, cfg, now, newID}
}

// Execute validates the declaration, reserves the invoice and signs the upload.
// Repeating it with the same key and body renews the URL for the same invoice.
func (u *RequestUpload) Execute(ctx context.Context, in RequestUploadInput) (RequestUploadOutput, error) {
	if err := u.validate(in); err != nil {
		return RequestUploadOutput{}, err
	}
	id := u.newID()
	inv, err := invoice.New(in.Tenant, id, in.Kind, invoice.Upload{Key: DocumentKey(in.Tenant, id), MIME: in.MIME, Size: in.Size, SHA256: in.SHA256}, u.now())
	if err != nil {
		return RequestUploadOutput{}, err
	}
	stored, replay, err := u.repo.Reserve(ctx, inv, port.Idempotency{KeyHash: digest(string(in.Tenant), in.IdempotencyKey), RequestHash: digest(string(in.Kind), fmt.Sprint(in.Size), in.SHA256, in.MIME)})
	if err != nil {
		return RequestUploadOutput{}, err
	}
	out := RequestUploadOutput{Invoice: stored, Replay: replay}
	if stored.Status != invoice.StatusPendingUpload {
		return out, nil
	}
	up, err := u.store.PresignUpload(ctx, stored.Upload.Key, stored.Upload.Size, stored.Upload.SHA256, u.cfg.URLTTL)
	if err != nil {
		return RequestUploadOutput{}, err
	}
	out.Upload = &up
	return out, nil
}

func (u *RequestUpload) validate(in RequestUploadInput) error {
	raw, err := base64.StdEncoding.DecodeString(in.SHA256)
	switch {
	case len(in.IdempotencyKey) == 0 || len(in.IdempotencyKey) > 255:
		return fmt.Errorf("%w: Idempotency-Key must have 1 to 255 characters", invoice.ErrInvalid)
	case in.Size <= 0 || in.Size > u.cfg.MaxBytes:
		return fmt.Errorf("%w: size must be between 1 and %d bytes", invoice.ErrInvalid, u.cfg.MaxBytes)
	case err != nil || len(raw) != sha256.Size:
		return fmt.Errorf("%w: sha256 must be the base64 encoding of a 32-byte digest", invoice.ErrInvalid)
	case magic[in.MIME] == "":
		return fmt.Errorf("%w: mime must be one of %v", invoice.ErrInvalid, slices.Sorted(maps.Keys(magic)))
	}
	_, err = invoice.ParseKind(string(in.Kind))
	return err
}

func digest(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		fmt.Fprintf(h, "%d:%s|", len(p), p)
	}
	return hex.EncodeToString(h.Sum(nil))
}
