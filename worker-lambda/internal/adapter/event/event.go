package event

import (
	"fmt"

	"github.com/skolldire/invoice-intake/worker-lambda/internal/domain/document"
)

const (
	TopicQueued         = "invoice.queued"
	TopicDocumentQueued = "document.queued"
)

type DocumentQueued struct {
	EventID    string `json:"event_id"`
	TenantID   string `json:"tenant_id"`
	InvoiceID  string `json:"invoice_id,omitempty"`
	DocumentID string `json:"document_id,omitempty"`
	Kind       string `json:"kind"`
	VersionID  string `json:"version_id"`
}

func (e DocumentQueued) ID() string {
	if e.DocumentID != "" {
		return e.DocumentID
	}
	return e.InvoiceID
}

func (e DocumentQueued) Validate() error {
	if e.DocumentID != "" && e.InvoiceID != "" {
		return fmt.Errorf("%w: event has two document IDs", document.ErrInvalid)
	}
	if _, err := document.ParseTenantID(e.TenantID); err != nil {
		return err
	}
	if _, err := document.ParseID(e.ID()); err != nil {
		return err
	}
	if _, err := document.ParseKind(e.Kind); err != nil {
		return err
	}
	if e.EventID == "" || len(e.EventID) > 128 || e.VersionID == "" || len(e.VersionID) > 1024 {
		return fmt.Errorf("%w: event id and version id are required", document.ErrInvalid)
	}
	return nil
}

func Aggregate(t document.TenantID, id document.ID) string {
	return "TENANT#" + string(t) + "#INVOICE#" + string(id)
}
