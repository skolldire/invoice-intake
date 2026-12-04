package listing

import (
	"context"
	"fmt"
	"testing"

	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

// pager serves 1-row pages of food receipts with a single invoice at the end.
type pager struct{ reads int }

func (p *pager) Page(_ context.Context, _ invoice.TenantID, month invoice.Month, cursor string, size int) ([]port.ListingRow, string, error) {
	p.reads++
	i := 0
	fmt.Sscan(cursor, &i)
	kind := invoice.KindReceipt
	if i == 9 {
		kind = invoice.KindInvoice
	}
	row := port.ListingRow{Month: month, Summary: invoice.Summary{ID: invoice.ID(fmt.Sprint("id", i)), Kind: kind, Date: string(month) + "-15"}}
	if i == 9 {
		return []port.ListingRow{row}, "", nil
	}
	return []port.ListingRow{row}, fmt.Sprint(i + 1), nil
}

func TestReadBudgetReturnsShortPageWithCursor(t *testing.T) {
	p := &pager{}
	w := Walker{Pager: p, MaxReads: 3}
	f := port.ListFilter{From: "2026-11-01", To: "2026-11-30", Kind: invoice.KindInvoice}
	page, err := w.List(context.Background(), "acme", f, "", 5)
	if err != nil || len(page.Items) != 0 || page.Next == "" || p.reads != 3 {
		t.Fatalf("page %+v reads %d err %v", page, p.reads, err)
	}
	for range 3 {
		if page, err = w.List(context.Background(), "acme", f, page.Next, 5); err != nil {
			t.Fatal(err)
		}
		if len(page.Items) > 0 {
			break
		}
	}
	if len(page.Items) != 1 || page.Items[0].Kind != invoice.KindInvoice || page.Next != "" {
		t.Fatalf("final page %+v", page)
	}
}

func TestRangeTrimming(t *testing.T) {
	f := port.ListFilter{From: "2026-10-10", To: "2026-11-20"}
	for date, want := range map[string]int{"2026-11-21": after, "2026-11-20": inside, "2026-10-10": inside, "2026-10-09": before} {
		if got := position(date, f); got != want {
			t.Errorf("%s: got %d want %d", date, got, want)
		}
	}
	if got := fmt.Sprint(monthsDesc("2025-12-31", "2026-02-01")); got != "[2026-02 2026-01 2025-12]" {
		t.Errorf("months %s", got)
	}
}
