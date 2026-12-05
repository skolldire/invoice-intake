package document

import (
	"testing"
	"time"
)

var now = time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)

func newInvoice(t *testing.T) ExpenseDocument {
	t.Helper()
	inv, err := New("acme", "abcdef12", KindReceipt, Upload{Key: "k", MIME: "application/pdf", Size: 10, SHA256: "x"}, now)
	if err != nil {
		t.Fatal(err)
	}
	return inv
}

func money(minor int64) *Money { return &Money{Minor: minor, Currency: "USD"} }

func TestMonthlyReport(t *testing.T) {
	processed := newInvoice(t)
	processed.Status = StatusProcessed
	processed.Extraction = &Extraction{Total: money(100), DocumentDate: "2026-10-30"}
	processed.Classification = &Classification{Category: CategoryFood, PromptVersion: "v1"}
	d, ok := processed.MonthlyDelta()
	if !ok || d.Month != "2026-10" || d.Minor != 100 || d.Category != CategoryFood {
		t.Fatalf("delta %+v", d)
	}
	rejected := newInvoice(t)
	if err := rejected.Fail("content_type_mismatch", now); err != nil {
		t.Fatal(err)
	}
	f, _ := rejected.MonthlyDelta()
	if _, ok := newInvoice(t).MonthlyDelta(); ok {
		t.Fatal("pending invoice produced a delta")
	}
	r := BuildMonthlyReport("2026-10", []MonthlyDelta{d, d,
		{Outcome: StatusProcessed, Currency: "EUR", Category: CategoryLodging, Count: 1, Minor: 9000},
		{Outcome: StatusProcessed, Count: 1}, f})
	if len(r.Currencies) != 2 || r.Currencies[0].Currency != "EUR" || r.Currencies[1].TotalMinor != 200 ||
		r.Currencies[1].ByCategory[CategoryFood] != 200 || r.WithoutTotal != 1 || r.Failed != 1 {
		t.Fatalf("unexpected report %+v", r)
	}
}

func TestParsers(t *testing.T) {
	for _, bad := range []string{"", "Acme", "-x", "a b"} {
		if _, err := ParseTenantID(bad); err == nil {
			t.Errorf("tenant %q accepted", bad)
		}
	}
	if _, err := ParseKind("receipt"); err != nil {
		t.Error(err)
	}
	if _, err := ParseKind("bill"); err == nil {
		t.Error("bill accepted")
	}
	if _, err := ParseMonth("2026-13"); err == nil {
		t.Error("month 13 accepted")
	}
}
