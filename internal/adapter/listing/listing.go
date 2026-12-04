// Package listing walks month-partitioned listing rows for any store. The
// partition key is TENANT#<t>#MONTH#<yyyy-mm>; rows are ordered newest first.
package listing

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"slices"
	"time"

	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

// Pager reads one page of a tenant's month partition, newest first.
type Pager interface {
	Page(ctx context.Context, tenant invoice.TenantID, month invoice.Month, cursor string, size int) (rows []port.ListingRow, next string, err error)
}

// Walker fills a page across months, filtering category and kind in the
// application and reading at most MaxReads index pages per request (ADR 0002).
type Walker struct {
	Pager    Pager
	MaxReads int
}

type cursor struct {
	Month invoice.Month `json:"m"`
	Inner string        `json:"c,omitempty"`
	Scope string        `json:"s"`
}

// List returns up to limit rows. A short page with a cursor means the read
// budget ran out before the page filled; the client continues with the cursor.
func (w Walker) List(ctx context.Context, tenant invoice.TenantID, f port.ListFilter, raw string, limit int) (port.ListPage, error) {
	months := monthsDesc(f.From, f.To)
	scope := scopeOf(tenant, f)
	i, inner := 0, ""
	if raw != "" {
		var c cursor
		blob, err := base64.RawURLEncoding.DecodeString(raw)
		if err != nil || len(blob) > 8<<10 || json.Unmarshal(blob, &c) != nil || c.Scope != scope {
			return port.ListPage{}, port.ErrInvalidCursor
		}
		if i = slices.Index(months, c.Month); i < 0 {
			return port.ListPage{}, port.ErrInvalidCursor
		}
		inner = c.Inner
	}
	page := port.ListPage{Items: []invoice.Summary{}}
	for reads := 0; i < len(months) && len(page.Items) < limit && reads < max(1, w.MaxReads); reads++ {
		rows, next, err := w.Pager.Page(ctx, tenant, months[i], inner, limit-len(page.Items))
		if err != nil {
			return port.ListPage{}, err
		}
		past := false
		for _, r := range rows {
			switch position(r.Summary.Date, f) {
			case after:
				continue
			case before:
				past = true
			}
			if past {
				break
			}
			if (f.Category == "" || r.Summary.Category == f.Category) && (f.Kind == "" || r.Summary.Kind == f.Kind) {
				page.Items = append(page.Items, r.Summary)
			}
		}
		if next == "" || past {
			i, inner = i+1, ""
		} else {
			inner = next
		}
	}
	if i < len(months) {
		blob, _ := json.Marshal(cursor{Month: months[i], Inner: inner, Scope: scope})
		page.Next = base64.RawURLEncoding.EncodeToString(blob)
	}
	return page, nil
}

const (
	inside = iota
	after
	before
)

// position trims the first and last month to the requested dates.
// TODO(go-engine aws/table range conditions): replace with a BETWEEN key
// condition on GSI1SK once aws/table supports it; this is the only place that
// trims ranges.
func position(date string, f port.ListFilter) int {
	switch {
	case date > f.To:
		return after
	case date < f.From:
		return before
	}
	return inside
}

func monthsDesc(from, to string) []invoice.Month {
	start, _ := time.Parse(time.DateOnly, from)
	end, _ := time.Parse(time.DateOnly, to)
	var out []invoice.Month
	for m := time.Date(end.Year(), end.Month(), 1, 0, 0, 0, 0, time.UTC); !m.Before(time.Date(start.Year(), start.Month(), 1, 0, 0, 0, 0, time.UTC)); m = m.AddDate(0, -1, 0) {
		out = append(out, invoice.Month(m.Format("2006-01")))
	}
	return out
}

// scopeOf binds a cursor to the tenant and every filter.
func scopeOf(t invoice.TenantID, f port.ListFilter) string {
	sum := sha256.Sum256([]byte(string(t) + "|" + f.From + "|" + f.To + "|" + string(f.Category) + "|" + string(f.Kind)))
	return hex.EncodeToString(sum[:12])
}

// Totals reads a month's totals rows.
type Totals interface {
	MonthlyTotals(ctx context.Context, tenant invoice.TenantID, month invoice.Month) ([]invoice.MonthlyDelta, error)
}

// Query implements port.InvoiceQuery from a walker and a totals reader.
type Query struct {
	Walker
	Totals
}
