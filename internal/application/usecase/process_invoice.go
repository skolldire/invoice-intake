package usecase

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

const (
	ConsumerStart   = "invoice-worker/start"
	ConsumerProcess = "invoice-worker/process"
)

type ProcessConfig struct {
	MaxAttempts int

	MaxExtraction time.Duration

	MaxThrottleWait time.Duration

	ClassifyReserve time.Duration
}

type ProcessInput struct {
	EventID   string
	TenantID  invoice.TenantID
	InvoiceID invoice.ID
	VersionID string

	Payload []byte
	Attempt int
}

type ProcessInvoice struct {
	repo       port.InvoiceStore
	store      port.ObjectStore
	extractor  port.Extractor
	classifier port.Classifier
	cfg        ProcessConfig
	now        func() time.Time
}

func NewProcessInvoice(repo port.InvoiceStore, store port.ObjectStore, extractor port.Extractor, classifier port.Classifier, cfg ProcessConfig, now func() time.Time) *ProcessInvoice {
	return &ProcessInvoice{repo, store, extractor, classifier, cfg, now}
}

func ExtractionToken(t invoice.TenantID, id invoice.ID, versionID string) string {
	sum := sha256.Sum256([]byte(string(t) + "/" + string(id) + "/" + versionID))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func (u *ProcessInvoice) Execute(ctx context.Context, in ProcessInput) error {
	inv, version, err := u.repo.Load(ctx, in.TenantID, in.InvoiceID)
	if err != nil {
		return err
	}
	if inv.Status.Terminal() {
		return nil
	}
	if inv.EventID != in.EventID || inv.Upload.VersionID != in.VersionID {
		return fmt.Errorf("%w: event does not match the queued invoice", port.ErrEventConflict)
	}
	if inv.Status == invoice.StatusQueued {
		if inv, version, err = u.start(ctx, inv, version, in); err != nil || inv.Status.Terminal() {
			return err
		}
	}
	if inv.Status != invoice.StatusProcessing {
		return fmt.Errorf("%w: unexpected status %s", invoice.ErrTransition, inv.Status)
	}
	ext, err := u.extractor.Collect(ctx, inv.JobID)
	switch {
	case errors.Is(err, port.ErrExtractionPending):
		if in.Attempt >= u.cfg.MaxAttempts || u.now().Sub(inv.ProcessingAt) > u.cfg.MaxExtraction {
			return u.fail(ctx, inv, version, in, "extraction_timeout")
		}
		return err
	case errors.Is(err, port.ErrExtractionFailed):
		return u.fail(ctx, inv, version, in, "extraction_failed")
	case err != nil:
		return err
	}
	if err := u.store.PutArtifact(ctx, ArtifactKey(inv.TenantID, inv.ID), ext); err != nil {
		return err
	}
	cls, err := u.classify(ctx, inv.Kind, ext)
	if err != nil {
		return err
	}
	if err := inv.Complete(ext, cls, u.now()); err != nil {
		return err
	}
	_, err = u.repo.ApplyOnce(ctx, inv, version, ConsumerProcess, in.EventID, in.Payload, terminalRows(inv))
	return err
}

func (u *ProcessInvoice) start(ctx context.Context, inv invoice.Invoice, version int64, in ProcessInput) (invoice.Invoice, int64, error) {
	jobID, err := u.extractor.Start(ctx, port.ExtractionSource{Key: inv.Upload.Key, VersionID: inv.Upload.VersionID, Token: ExtractionToken(inv.TenantID, inv.ID, inv.Upload.VersionID)})
	if errors.Is(err, port.ErrInvalidDocument) {
		if err := u.fail(ctx, inv, version, in, "invalid_document"); err != nil {
			return inv, version, err
		}
		inv.Status = invoice.StatusFailed
		return inv, version, nil
	}
	if err != nil {
		return inv, version, err
	}
	if err := inv.StartProcessing(jobID, u.now()); err != nil {
		return inv, version, err
	}
	if _, err := u.repo.ApplyOnce(ctx, inv, version, ConsumerStart, in.EventID, in.Payload, port.TxRows{Listing: ListingFor(inv)}); err != nil {
		return inv, version, err
	}

	return u.repo.Load(ctx, inv.TenantID, inv.ID)
}

func (u *ProcessInvoice) classify(ctx context.Context, kind invoice.Kind, ext invoice.Extraction) (invoice.Classification, error) {
	in := port.ClassificationInput{Kind: kind, Vendor: ext.Vendor, Currency: ext.Currency, Total: ext.Total}
	items := ext.Bounded().Items
	for _, item := range items[:min(20, len(items))] {
		in.Items = append(in.Items, item.Description)
	}
	cls, err := u.classifier.Classify(ctx, in)
	var throttled *port.ThrottledError
	if errors.As(err, &throttled) && u.waitFitsMessageDeadline(ctx, throttled.RetryAfter) {
		select {
		case <-time.After(throttled.RetryAfter):
		case <-ctx.Done():
			return cls, ctx.Err()
		}
		cls, err = u.classifier.Classify(ctx, in)
	}
	if errors.Is(err, port.ErrClassification) {
		return needsReviewClassification(), nil
	}
	return cls, err
}

func needsReviewClassification() invoice.Classification {
	return invoice.Classification{Category: invoice.CategoryOther, PromptVersion: "none", Anomalies: []invoice.Anomaly{invoice.AnomalyClassificationFailed}}
}

func (u *ProcessInvoice) waitFitsMessageDeadline(ctx context.Context, wait time.Duration) bool {
	if wait > u.cfg.MaxThrottleWait {
		return false
	}
	deadline, ok := ctx.Deadline()
	return !ok || time.Until(deadline) > wait+u.cfg.ClassifyReserve
}

func (u *ProcessInvoice) fail(ctx context.Context, inv invoice.Invoice, version int64, in ProcessInput, reason string) error {
	if err := inv.Fail(reason, u.now()); err != nil {
		return err
	}
	_, err := u.repo.ApplyOnce(ctx, inv, version, ConsumerProcess, in.EventID, in.Payload, terminalRows(inv))
	return err
}
