package listing

import (
	"context"
	"fmt"
	"testing"

	"github.com/skolldire/invoice-intake/invoice-api/internal/application/port"
	"github.com/skolldire/invoice-intake/invoice-api/internal/domain/document"
)

type pager struct{ reads int }

func (p *pager) Page(_ context.Context, _ document.TenantID, month document.Month, from, to, cursor string, size int) ([]port.ListingRow, string, error) {
	p.reads++
	i := 0
	fmt.Sscan(cursor, &i)
	kind := document.KindReceipt
	if i == 9 {
		kind = document.KindInvoice
	}
	row := port.ListingRow{Month: month, Summary: document.Summary{ID: document.ID(fmt.Sprint("id", i)), Kind: kind, Date: string(month) + "-15"}}
	if i == 9 {
		return []port.ListingRow{row}, "", nil
	}
	return []port.ListingRow{row}, fmt.Sprint(i + 1), nil
}

func TestReadBudgetReturnsShortPageWithCursor(t *testing.T) {
	p := &pager{}
	w := Walker{Pager: p, MaxReads: 3}
	f := port.ListFilter{From: "2026-11-01", To: "2026-11-30", Kind: document.KindInvoice}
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
	if len(page.Items) != 1 || page.Items[0].Kind != document.KindInvoice || page.Next != "" {
		t.Fatalf("final page %+v", page)
	}
}

func TestMonthsDescending(t *testing.T) {
	if got := fmt.Sprint(monthsDesc("2025-12-31", "2026-02-01")); got != "[2026-02 2026-01 2025-12]" {
		t.Errorf("months %s", got)
	}
}
