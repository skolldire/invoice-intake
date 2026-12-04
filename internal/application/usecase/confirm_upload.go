package usecase

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

var ErrContentTypeMismatch = errors.New("uploaded bytes are not the declared document type")

const ConsumerConfirm = "invoice-api/confirm"

func QueuedEventID(t invoice.TenantID, id invoice.ID) string {
	sum := sha256.Sum256([]byte(string(t) + "/" + string(id)))
	return "invoice.queued." + hex.EncodeToString(sum[:16])
}

func ListingFor(inv invoice.Invoice) port.ListingRow {
	s := inv.Summarize()
	return port.ListingRow{Month: invoice.MonthOf(s.Date), Sort: s.Date + "#" + string(s.ID), Summary: s}
}

func terminalRows(inv invoice.Invoice) port.TxRows {
	rows := port.TxRows{Listing: ListingFor(inv)}
	if d, ok := inv.MonthlyDelta(); ok {
		rows.Monthly = &d
	}
	return rows
}

type ConfirmUpload struct {
	repo  port.InvoiceStore
	store port.ObjectStore
	now   func() time.Time
}

func NewConfirmUpload(repo port.InvoiceStore, store port.ObjectStore, now func() time.Time) *ConfirmUpload {
	return &ConfirmUpload{repo, store, now}
}

func (u *ConfirmUpload) Execute(ctx context.Context, tenant invoice.TenantID, id invoice.ID, headers map[string]string) (invoice.Invoice, error) {
	inv, version, err := u.repo.Load(ctx, tenant, id)
	if err != nil {
		return invoice.Invoice{}, err
	}
	if inv.Status != invoice.StatusPendingUpload {
		if inv.FailureReason == reasonContentType {
			return inv, ErrContentTypeMismatch
		}
		return inv, nil
	}
	obj, err := u.store.Confirm(ctx, inv.Upload.Key, inv.Upload.Size, inv.Upload.SHA256)
	if err != nil {
		return invoice.Invoice{}, err
	}
	if obj.VersionID == "" {
		return invoice.Invoice{}, port.ErrStorageMisconfig
	}
	sig := magic[inv.Upload.MIME]
	head, err := u.store.Head(ctx, inv.Upload.Key, obj.VersionID, int64(len(sig)))
	if err != nil {
		return invoice.Invoice{}, err
	}
	if !strings.HasPrefix(string(head), sig) {
		return u.reject(ctx, inv, version, obj.VersionID)
	}
	if err := inv.Queue(obj.VersionID, obj.ETag, QueuedEventID(tenant, id), u.now()); err != nil {
		return invoice.Invoice{}, err
	}
	if err := u.repo.StageQueued(ctx, inv, version, headers, port.TxRows{Listing: ListingFor(inv), Signal: true}); err != nil {
		return u.concurrent(ctx, tenant, id, err)
	}
	return inv, nil
}

const reasonContentType = "content_type_mismatch"

func (u *ConfirmUpload) reject(ctx context.Context, inv invoice.Invoice, version int64, versionID string) (invoice.Invoice, error) {
	if err := inv.Fail(reasonContentType, u.now()); err != nil {
		return invoice.Invoice{}, err
	}
	inv.Upload.VersionID = versionID
	if _, err := u.repo.ApplyOnce(ctx, inv, version, ConsumerConfirm, "upload.rejected."+versionID, []byte(versionID), terminalRows(inv)); err != nil {
		return u.concurrent(ctx, inv.TenantID, inv.ID, err)
	}
	return inv, ErrContentTypeMismatch
}

func (u *ConfirmUpload) concurrent(ctx context.Context, tenant invoice.TenantID, id invoice.ID, err error) (invoice.Invoice, error) {
	if !errors.Is(err, port.ErrVersionConflict) {
		return invoice.Invoice{}, err
	}
	current, _, loadErr := u.repo.Load(ctx, tenant, id)
	if loadErr != nil || current.Status == invoice.StatusPendingUpload {
		return invoice.Invoice{}, errors.Join(err, loadErr)
	}
	if current.FailureReason == reasonContentType {
		return current, ErrContentTypeMismatch
	}
	return current, nil
}
