package listing

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"slices"
	"time"

	"github.com/skolldire/invoice-intake/invoice-api/internal/application/port"
	"github.com/skolldire/invoice-intake/invoice-api/internal/domain/document"
)

type Pager interface {
	Page(ctx context.Context, tenant document.TenantID, month document.Month, from, to, cursor string, size int) (rows []port.ListingRow, next string, err error)
}

type Walker struct {
	Pager    Pager
	MaxReads int
}

type cursor struct {
	Month  document.Month `json:"m"`
	Inner  string         `json:"c,omitempty"`
	Scope  string         `json:"s"`
	Size   int            `json:"n,omitempty"`
	Offset int            `json:"o,omitempty"`
}

func (w Walker) List(ctx context.Context, tenant document.TenantID, f port.ListFilter, raw string, limit int) (port.ListPage, error) {
	months := monthsDesc(f.From, f.To)
	scope := scopeOf(tenant, f)
	i, inner, offset, size := 0, "", 0, limit
	if raw != "" {
		var c cursor
		blob, err := base64.RawURLEncoding.DecodeString(raw)
		if err != nil || len(blob) > 8<<10 || json.Unmarshal(blob, &c) != nil || c.Scope != scope {
			return port.ListPage{}, port.ErrInvalidCursor
		}
		if i = slices.Index(months, c.Month); i < 0 {
			return port.ListPage{}, port.ErrInvalidCursor
		}
		if c.Size < 0 || c.Size > 100 || c.Offset < 0 || (c.Offset > 0 && c.Offset >= c.Size) {
			return port.ListPage{}, port.ErrInvalidCursor
		}
		inner, offset = c.Inner, c.Offset
		if c.Size > 0 {
			size = c.Size
		}
	}
	page := port.ListPage{Items: []document.Summary{}}
	for reads := 0; i < len(months) && len(page.Items) < limit && reads < max(1, w.MaxReads); reads++ {
		rows, next, err := w.Pager.Page(ctx, tenant, months[i], f.From, f.To, inner, size)
		if err != nil {
			return port.ListPage{}, err
		}
		start := min(offset, len(rows))
		for j, r := range rows[start:] {
			if (f.Category == "" || r.Summary.Category == f.Category) && (f.Kind == "" || r.Summary.Kind == f.Kind) {
				page.Items = append(page.Items, r.Summary)
				if len(page.Items) == limit && start+j+1 < len(rows) {
					page.Next = encode(cursor{Month: months[i], Inner: inner, Scope: scope, Size: size, Offset: start + j + 1})
					return page, nil
				}
			}
		}
		offset = 0
		if next == "" {
			i, inner = i+1, ""
		} else {
			inner = next
		}
	}
	if i < len(months) {
		page.Next = encode(cursor{Month: months[i], Inner: inner, Scope: scope, Size: size})
	}
	return page, nil
}

func encode(c cursor) string {
	blob, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(blob)
}

func monthsDesc(from, to string) []document.Month {
	start, _ := time.Parse(time.DateOnly, from)
	end, _ := time.Parse(time.DateOnly, to)
	var out []document.Month
	for m := time.Date(end.Year(), end.Month(), 1, 0, 0, 0, 0, time.UTC); !m.Before(time.Date(start.Year(), start.Month(), 1, 0, 0, 0, 0, time.UTC)); m = m.AddDate(0, -1, 0) {
		out = append(out, document.Month(m.Format("2006-01")))
	}
	return out
}

func scopeOf(t document.TenantID, f port.ListFilter) string {
	sum := sha256.Sum256([]byte(string(t) + "|" + f.From + "|" + f.To + "|" + string(f.Category) + "|" + string(f.Kind)))
	return hex.EncodeToString(sum[:12])
}

type Totals interface {
	MonthlyTotals(ctx context.Context, tenant document.TenantID, month document.Month) ([]document.MonthlyDelta, error)
}

type Query struct {
	Walker
	Totals
}
