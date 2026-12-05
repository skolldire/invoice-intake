package usecase

import (
	"context"
	"fmt"
	"time"

	"github.com/skolldire/invoice-intake/invoice-api/internal/application/port"
	"github.com/skolldire/invoice-intake/invoice-api/internal/domain/document"
)

type GetDocument struct{ repo port.DocumentStore }

func NewGetDocument(repo port.DocumentStore) *GetDocument { return &GetDocument{repo} }

func (u *GetDocument) Execute(ctx context.Context, tenant document.TenantID, id document.ID) (document.ExpenseDocument, error) {
	inv, _, err := u.repo.Load(ctx, tenant, id)
	return inv, err
}

const MaxListRange = 366 * 24 * time.Hour

type ListDocuments struct{ query port.DocumentQuery }

func NewListDocuments(query port.DocumentQuery) *ListDocuments { return &ListDocuments{query} }

func (u *ListDocuments) Execute(ctx context.Context, tenant document.TenantID, f port.ListFilter, cursor string, limit int) (port.ListPage, error) {
	from, errFrom := time.Parse(time.DateOnly, f.From)
	to, errTo := time.Parse(time.DateOnly, f.To)
	switch {
	case errFrom != nil || errTo != nil:
		return port.ListPage{}, fmt.Errorf("%w: from and to must be YYYY-MM-DD", document.ErrInvalid)
	case to.Before(from) || to.Sub(from) > MaxListRange:
		return port.ListPage{}, fmt.Errorf("%w: to must follow from by at most 366 days", document.ErrInvalid)
	case limit < 1 || limit > 100:
		return port.ListPage{}, fmt.Errorf("%w: limit must be between 1 and 100", document.ErrInvalid)
	}
	if f.Category != "" {
		if _, err := document.ParseCategory(string(f.Category)); err != nil {
			return port.ListPage{}, err
		}
	}
	if f.Kind != "" {
		if _, err := document.ParseKind(string(f.Kind)); err != nil {
			return port.ListPage{}, err
		}
	}
	return u.query.List(ctx, tenant, f, cursor, limit)
}

type MonthlyReport struct{ query port.DocumentQuery }

func NewMonthlyReport(query port.DocumentQuery) *MonthlyReport { return &MonthlyReport{query} }

func (u *MonthlyReport) Execute(ctx context.Context, tenant document.TenantID, month document.Month) (document.MonthlyReport, error) {
	rows, err := u.query.MonthlyTotals(ctx, tenant, month)
	if err != nil {
		return document.MonthlyReport{}, err
	}
	return document.BuildMonthlyReport(month, rows), nil
}
