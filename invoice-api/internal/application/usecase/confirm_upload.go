package usecase

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/skolldire/invoice-intake/invoice-api/internal/application/port"
	"github.com/skolldire/invoice-intake/invoice-api/internal/domain/document"
)

var ErrContentTypeMismatch = errors.New("uploaded bytes are not the declared document type")

const ConsumerConfirm = "invoice-api/confirm"

func QueuedEventID(t document.TenantID, id document.ID) string {
	return "invoice.queued." + queuedEventSuffix(t, id)
}

func DocumentQueuedEventID(t document.TenantID, id document.ID) string {
	return "document.queued." + queuedEventSuffix(t, id)
}

func queuedEventSuffix(t document.TenantID, id document.ID) string {
	sum := sha256.Sum256([]byte(string(t) + "/" + string(id)))
	return hex.EncodeToString(sum[:16])
}

func ListingFor(inv document.ExpenseDocument) port.ListingRow {
	s := inv.Summarize()
	return port.ListingRow{Month: document.MonthOf(s.Date), Sort: s.Date + "#" + string(s.ID), Summary: s}
}

func terminalRows(inv document.ExpenseDocument) port.TxRows {
	rows := port.TxRows{Listing: ListingFor(inv)}
	if d, ok := inv.MonthlyDelta(); ok {
		rows.Monthly = &d
	}
	return rows
}

type ConfirmUpload struct {
	repo  port.DocumentStore
	store port.ObjectStore
	now   func() time.Time
}

func NewConfirmUpload(repo port.DocumentStore, store port.ObjectStore, now func() time.Time) *ConfirmUpload {
	return &ConfirmUpload{repo, store, now}
}

func (u *ConfirmUpload) Execute(ctx context.Context, tenant document.TenantID, id document.ID, headers map[string]string) (document.ExpenseDocument, error) {
	inv, version, err := u.repo.Load(ctx, tenant, id)
	if err != nil {
		return document.ExpenseDocument{}, err
	}
	if inv.Status != document.StatusPendingUpload {
		if inv.FailureReason == reasonContentType {
			return inv, ErrContentTypeMismatch
		}
		return inv, nil
	}
	obj, err := u.store.Confirm(ctx, inv.Upload.Key, inv.Upload.Size, inv.Upload.SHA256)
	if err != nil {
		return document.ExpenseDocument{}, err
	}
	if obj.VersionID == "" {
		return document.ExpenseDocument{}, port.ErrStorageMisconfig
	}
	sig := magic[inv.Upload.MIME]
	head, err := u.store.Head(ctx, inv.Upload.Key, obj.VersionID, int64(len(sig)))
	if err != nil {
		return document.ExpenseDocument{}, err
	}
	if (strings.HasPrefix(inv.EventID, "document.queued.") && obj.ContentType != inv.Upload.MIME) ||
		!strings.HasPrefix(string(head), sig) {
		return u.reject(ctx, inv, version, obj.VersionID)
	}
	eventID := inv.EventID
	if eventID == "" {
		eventID = QueuedEventID(tenant, id)
	}
	if err := inv.Queue(obj.VersionID, obj.ETag, eventID, u.now()); err != nil {
		return document.ExpenseDocument{}, err
	}
	if err := u.repo.StageQueued(ctx, inv, version, headers, port.TxRows{Listing: ListingFor(inv), Signal: true}); err != nil {
		return u.concurrent(ctx, tenant, id, err)
	}
	return inv, nil
}

const reasonContentType = "content_type_mismatch"

func (u *ConfirmUpload) reject(ctx context.Context, inv document.ExpenseDocument, version int64, versionID string) (document.ExpenseDocument, error) {
	if err := inv.Fail(reasonContentType, u.now()); err != nil {
		return document.ExpenseDocument{}, err
	}
	inv.Upload.VersionID = versionID
	if _, err := u.repo.ApplyOnce(ctx, inv, version, ConsumerConfirm, "upload.rejected."+versionID, []byte(versionID), terminalRows(inv)); err != nil {
		return u.concurrent(ctx, inv.TenantID, inv.ID, err)
	}
	return inv, ErrContentTypeMismatch
}

func (u *ConfirmUpload) concurrent(ctx context.Context, tenant document.TenantID, id document.ID, err error) (document.ExpenseDocument, error) {
	if !errors.Is(err, port.ErrVersionConflict) {
		return document.ExpenseDocument{}, err
	}
	current, _, loadErr := u.repo.Load(ctx, tenant, id)
	if loadErr != nil || current.Status == document.StatusPendingUpload {
		return document.ExpenseDocument{}, errors.Join(err, loadErr)
	}
	if current.FailureReason == reasonContentType {
		return current, ErrContentTypeMismatch
	}
	return current, nil
}
