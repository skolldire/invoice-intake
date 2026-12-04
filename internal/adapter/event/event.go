// Package event defines the invoice.queued wire contract shared by the stores,
// the relay and the SQS handler.
package event

import (
	"encoding/json"
	"fmt"
	"maps"
	"strings"

	"github.com/skolldire/go-engine/outbox"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

// TopicQueued names the event published when an invoice is ready for processing.
const TopicQueued = "invoice.queued"

// InvoiceQueued is the event payload. Its fields are stable: the worker inbox
// fingerprints the re-encoded struct, so adding volatile fields such as publish
// timestamps would turn every redelivery into a conflict.
type InvoiceQueued struct {
	EventID   string `json:"event_id"`
	TenantID  string `json:"tenant_id"`
	InvoiceID string `json:"invoice_id"`
	Kind      string `json:"kind"`
	VersionID string `json:"version_id"`
}

// Validate rejects payloads that can never be processed.
func (e InvoiceQueued) Validate() error {
	if _, err := invoice.ParseTenantID(e.TenantID); err != nil {
		return err
	}
	if _, err := invoice.ParseID(e.InvoiceID); err != nil {
		return err
	}
	if _, err := invoice.ParseKind(e.Kind); err != nil {
		return err
	}
	if e.EventID == "" || len(e.EventID) > 128 || e.VersionID == "" || len(e.VersionID) > 1024 {
		return fmt.Errorf("%w: event id and version id are required", invoice.ErrInvalid)
	}
	return nil
}

// Aggregate is the tenant-scoped durable aggregate ID of an invoice.
func Aggregate(t invoice.TenantID, id invoice.ID) string {
	return "TENANT#" + string(t) + "#INVOICE#" + string(id)
}

// ParseAggregate splits an aggregate ID.
func ParseAggregate(s string) (invoice.TenantID, invoice.ID, bool) {
	rest, ok := strings.CutPrefix(s, "TENANT#")
	t, id, found := strings.Cut(rest, "#INVOICE#")
	return invoice.TenantID(t), invoice.ID(id), ok && found && t != "" && id != ""
}

// Queued builds the outbox event of a queued invoice. Headers carry correlation
// data only and are bounded by the outbox event validation.
func Queued(inv invoice.Invoice, headers map[string]string) (outbox.Event, error) {
	body, err := json.Marshal(InvoiceQueued{EventID: inv.EventID, TenantID: string(inv.TenantID), InvoiceID: string(inv.ID), Kind: string(inv.Kind), VersionID: inv.Upload.VersionID})
	if err != nil {
		return outbox.Event{}, err
	}
	h := maps.Clone(headers)
	if h == nil {
		h = map[string]string{}
	}
	h["tenant_id"], h["invoice_id"] = string(inv.TenantID), string(inv.ID)
	ev := outbox.Event{ID: inv.EventID, Topic: TopicQueued, Key: Aggregate(inv.TenantID, inv.ID), ContentType: "application/json", Body: body, Headers: h}
	return ev, ev.Validate(16 << 10)
}
