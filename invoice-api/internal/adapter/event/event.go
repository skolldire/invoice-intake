package event

import (
	"encoding/json"
	"maps"
	"strings"

	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/invoice-intake/invoice-api/internal/domain/document"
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

func Aggregate(t document.TenantID, id document.ID) string {
	return "TENANT#" + string(t) + "#INVOICE#" + string(id)
}

func Queued(inv document.ExpenseDocument, headers map[string]string) (outbox.Event, error) {
	message := DocumentQueued{EventID: inv.EventID, TenantID: string(inv.TenantID), Kind: string(inv.Kind), VersionID: inv.Upload.VersionID}
	topic := TopicQueued
	if strings.HasPrefix(inv.EventID, TopicDocumentQueued+".") {
		topic = TopicDocumentQueued
		message.DocumentID = string(inv.ID)
	} else {
		message.InvoiceID = string(inv.ID)
	}
	body, err := json.Marshal(message)
	if err != nil {
		return outbox.Event{}, err
	}
	h := maps.Clone(headers)
	if h == nil {
		h = map[string]string{}
	}
	h["tenant_id"] = string(inv.TenantID)
	if topic == TopicDocumentQueued {
		h["document_id"] = string(inv.ID)
	} else {
		h["invoice_id"] = string(inv.ID)
	}
	ev := outbox.Event{ID: inv.EventID, Topic: topic, Key: Aggregate(inv.TenantID, inv.ID), ContentType: "application/json", Body: body, Headers: h}
	return ev, ev.Validate(16 << 10)
}
