package usecase

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/skolldire/invoice-intake/worker-lambda/internal/application/port"
	"github.com/skolldire/invoice-intake/worker-lambda/internal/domain/document"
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
	EventID    string
	TenantID   document.TenantID
	DocumentID document.ID
	VersionID  string

	Payload []byte
	Attempt int
}

type ProcessDocument struct {
	repo       port.DocumentStore
	store      port.ObjectStore
	extractor  port.Extractor
	classifier port.Classifier
	cfg        ProcessConfig
	now        func() time.Time
}

func NewProcessDocument(repo port.DocumentStore, store port.ObjectStore, extractor port.Extractor, classifier port.Classifier, cfg ProcessConfig, now func() time.Time) *ProcessDocument {
	return &ProcessDocument{repo, store, extractor, classifier, cfg, now}
}

func ExtractionToken(t document.TenantID, id document.ID, versionID string) string {
	sum := sha256.Sum256([]byte(string(t) + "/" + string(id) + "/" + versionID))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func (u *ProcessDocument) Execute(ctx context.Context, in ProcessInput) error {
	inv, version, err := u.repo.Load(ctx, in.TenantID, in.DocumentID)
	if err != nil {
		return err
	}
	if inv.Status.Terminal() {
		return nil
	}
	if inv.EventID != in.EventID || inv.Upload.VersionID != in.VersionID {
		return fmt.Errorf("%w: event does not match the queued document", port.ErrEventConflict)
	}
	if inv.Status == document.StatusQueued {
		if inv, version, err = u.start(ctx, inv, version, in); err != nil || inv.Status.Terminal() {
			return err
		}
	}
	if inv.Status != document.StatusProcessing {
		return fmt.Errorf("%w: unexpected status %s", document.ErrTransition, inv.Status)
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

func (u *ProcessDocument) start(ctx context.Context, inv document.ExpenseDocument, version int64, in ProcessInput) (document.ExpenseDocument, int64, error) {
	jobID, err := u.extractor.Start(ctx, port.ExtractionSource{Key: inv.Upload.Key, VersionID: inv.Upload.VersionID, Token: ExtractionToken(inv.TenantID, inv.ID, inv.Upload.VersionID)})
	if errors.Is(err, port.ErrInvalidDocument) {
		if err := u.fail(ctx, inv, version, in, "invalid_document"); err != nil {
			return inv, version, err
		}
		inv.Status = document.StatusFailed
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

func (u *ProcessDocument) classify(ctx context.Context, kind document.Kind, ext document.Extraction) (document.Classification, error) {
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

func needsReviewClassification() document.Classification {
	return document.Classification{Category: document.CategoryOther, PromptVersion: "none", Anomalies: []document.Anomaly{document.AnomalyClassificationFailed}}
}

func (u *ProcessDocument) waitFitsMessageDeadline(ctx context.Context, wait time.Duration) bool {
	if wait > u.cfg.MaxThrottleWait {
		return false
	}
	deadline, ok := ctx.Deadline()
	return !ok || time.Until(deadline) > wait+u.cfg.ClassifyReserve
}

func (u *ProcessDocument) fail(ctx context.Context, inv document.ExpenseDocument, version int64, in ProcessInput, reason string) error {
	if err := inv.Fail(reason, u.now()); err != nil {
		return err
	}
	_, err := u.repo.ApplyOnce(ctx, inv, version, ConsumerProcess, in.EventID, in.Payload, terminalRows(inv))
	return err
}
