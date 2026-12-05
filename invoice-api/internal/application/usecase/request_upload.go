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

	"github.com/skolldire/invoice-intake/invoice-api/internal/application/port"
	"github.com/skolldire/invoice-intake/invoice-api/internal/domain/document"
)

var magic = map[string]string{
	"application/pdf": "%PDF-",
	"image/png":       "\x89PNG\r\n\x1a\n",
	"image/jpeg":      "\xff\xd8\xff",
}

func DocumentKey(t document.TenantID, id document.ID) string {
	return fmt.Sprintf("tenants/%s/invoices/%s/document", t, id)
}

type UploadConfig struct {
	MaxBytes int64
	URLTTL   time.Duration
}

type RequestUploadInput struct {
	Tenant           document.TenantID
	IdempotencyKey   string
	Kind             document.Kind
	Size             int64
	SHA256           string
	MIME             string
	DocumentContract bool
}

type RequestUploadOutput struct {
	Document document.ExpenseDocument
	Upload   *port.PresignedUpload
	Replay   bool
}

type RequestUpload struct {
	repo  port.DocumentReservations
	store port.ObjectStore
	cfg   UploadConfig
	now   func() time.Time
	newID func() document.ID
}

func NewRequestUpload(repo port.DocumentReservations, store port.ObjectStore, cfg UploadConfig, now func() time.Time, newID func() document.ID) *RequestUpload {
	return &RequestUpload{repo, store, cfg, now, newID}
}

func (u *RequestUpload) Execute(ctx context.Context, in RequestUploadInput) (RequestUploadOutput, error) {
	if err := u.validate(in); err != nil {
		return RequestUploadOutput{}, err
	}
	id := u.newID()
	inv, err := document.New(in.Tenant, id, in.Kind, document.Upload{Key: DocumentKey(in.Tenant, id), MIME: in.MIME, Size: in.Size, SHA256: in.SHA256}, u.now())
	if err != nil {
		return RequestUploadOutput{}, err
	}
	if in.DocumentContract {
		inv.EventID = DocumentQueuedEventID(in.Tenant, id)
	}
	stored, replay, err := u.repo.Reserve(ctx, inv, port.Idempotency{KeyHash: digest(string(in.Tenant), in.IdempotencyKey), RequestHash: digest(string(in.Kind), fmt.Sprint(in.Size), in.SHA256, in.MIME)})
	if err != nil {
		return RequestUploadOutput{}, err
	}
	out := RequestUploadOutput{Document: stored, Replay: replay}
	if stored.Status != document.StatusPendingUpload {
		return out, nil
	}
	up, err := u.store.PresignUpload(ctx, stored.Upload.Key, stored.Upload.Size, stored.Upload.SHA256, stored.Upload.MIME, u.cfg.URLTTL)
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
		return fmt.Errorf("%w: Idempotency-Key must have 1 to 255 characters", document.ErrInvalid)
	case in.Size <= 0 || in.Size > u.cfg.MaxBytes:
		return fmt.Errorf("%w: size must be between 1 and %d bytes", document.ErrInvalid, u.cfg.MaxBytes)
	case err != nil || len(raw) != sha256.Size:
		return fmt.Errorf("%w: sha256 must be the base64 encoding of a 32-byte digest", document.ErrInvalid)
	case magic[in.MIME] == "":
		return fmt.Errorf("%w: mime must be one of %v", document.ErrInvalid, slices.Sorted(maps.Keys(magic)))
	}
	_, err = document.ParseKind(string(in.Kind))
	return err
}

func digest(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		fmt.Fprintf(h, "%d:%s|", len(p), p)
	}
	return hex.EncodeToString(h.Sum(nil))
}
