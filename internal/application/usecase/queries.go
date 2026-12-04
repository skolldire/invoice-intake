package usecase

import (
	"context"
	"fmt"
	"time"

	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

// GetInvoice reads the authoritative state of one invoice.
type GetInvoice struct{ repo port.InvoiceStore }

// NewGetInvoice wires the use case.
func NewGetInvoice(repo port.InvoiceStore) *GetInvoice { return &GetInvoice{repo} }

// Execute returns the invoice or port.ErrNotFound, also for another tenant's invoice.
func (u *GetInvoice) Execute(ctx context.Context, tenant invoice.TenantID, id invoice.ID) (invoice.Invoice, error) {
	inv, _, err := u.repo.Load(ctx, tenant, id)
	return inv, err
}

// MaxListRange bounds how many months one listing may span.
const MaxListRange = 366 * 24 * time.Hour

// ListInvoices pages through the listing rows, newest document date first.
type ListInvoices struct{ query port.InvoiceQuery }

// NewListInvoices wires the use case.
func NewListInvoices(query port.InvoiceQuery) *ListInvoices { return &ListInvoices{query} }

// Execute validates the filter and reads one page.
func (u *ListInvoices) Execute(ctx context.Context, tenant invoice.TenantID, f port.ListFilter, cursor string, limit int) (port.ListPage, error) {
	from, errFrom := time.Parse(time.DateOnly, f.From)
	to, errTo := time.Parse(time.DateOnly, f.To)
	switch {
	case errFrom != nil || errTo != nil:
		return port.ListPage{}, fmt.Errorf("%w: from and to must be YYYY-MM-DD", invoice.ErrInvalid)
	case to.Before(from) || to.Sub(from) > MaxListRange:
		return port.ListPage{}, fmt.Errorf("%w: to must follow from by at most 366 days", invoice.ErrInvalid)
	case limit < 1 || limit > 100:
		return port.ListPage{}, fmt.Errorf("%w: limit must be between 1 and 100", invoice.ErrInvalid)
	}
	if f.Category != "" {
		if _, err := invoice.ParseCategory(string(f.Category)); err != nil {
			return port.ListPage{}, err
		}
	}
	if f.Kind != "" {
		if _, err := invoice.ParseKind(string(f.Kind)); err != nil {
			return port.ListPage{}, err
		}
	}
	return u.query.List(ctx, tenant, f, cursor, limit)
}

// MonthlyReport aggregates a month's processed documents by currency and category.
type MonthlyReport struct{ query port.InvoiceQuery }

// NewMonthlyReport wires the use case.
func NewMonthlyReport(query port.InvoiceQuery) *MonthlyReport { return &MonthlyReport{query} }

// Execute reads the month's totals rows, which change only with terminal states.
func (u *MonthlyReport) Execute(ctx context.Context, tenant invoice.TenantID, month invoice.Month) (invoice.MonthlyReport, error) {
	rows, err := u.query.MonthlyTotals(ctx, tenant, month)
	if err != nil {
		return invoice.MonthlyReport{}, err
	}
	return invoice.BuildMonthlyReport(month, rows), nil
}
