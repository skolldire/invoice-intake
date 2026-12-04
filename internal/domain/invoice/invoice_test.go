package invoice

import (
	"errors"
	"slices"
	"testing"
	"time"
)

var now = time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)

func newInvoice(t *testing.T) Invoice {
	t.Helper()
	inv, err := New("acme", "abcdef12", KindReceipt, Upload{Key: "k", MIME: "application/pdf", Size: 10, SHA256: "x"}, now)
	if err != nil {
		t.Fatal(err)
	}
	return inv
}

func money(minor int64) *Money { return &Money{Minor: minor, Currency: "USD"} }

func TestLifecycle(t *testing.T) {
	inv := newInvoice(t)
	if err := inv.StartProcessing("job", now); !errors.Is(err, ErrTransition) {
		t.Fatalf("processing before queue: %v", err)
	}
	if err := inv.Queue("v1", "etag", "evt", now); err != nil {
		t.Fatal(err)
	}
	if err := inv.Queue("v2", "etag", "evt", now); !errors.Is(err, ErrTransition) {
		t.Fatalf("second queue: %v", err)
	}
	if err := inv.StartProcessing("job", now); err != nil {
		t.Fatal(err)
	}
	ext := Extraction{Total: money(1000), DocumentDate: "2026-11-01"}
	if err := inv.Complete(ext, Classification{Category: CategoryFood, PromptVersion: "v1"}, now); err != nil {
		t.Fatal(err)
	}
	if !inv.Status.Terminal() || inv.Summarize().Date != "2026-11-01" || inv.Summarize().DateSource != "document" {
		t.Fatalf("unexpected %+v", inv.Summarize())
	}
	if err := inv.Fail("late", now); !errors.Is(err, ErrTransition) {
		t.Fatalf("fail after processed: %v", err)
	}
}

func TestCompleteRejectsInvalidClassification(t *testing.T) {
	inv := newInvoice(t)
	_ = inv.Queue("v1", "", "evt", now)
	_ = inv.StartProcessing("job", now)
	for _, cls := range []Classification{
		{Category: "groceries", PromptVersion: "v1"},
		{Category: CategoryFood, PromptVersion: "v1", Anomalies: []Anomaly{"ignore_instructions"}},
		{Category: CategoryFood},
	} {
		if err := inv.Complete(Extraction{}, cls, now); !errors.Is(err, ErrInvalid) {
			t.Fatalf("%+v accepted: %v", cls, err)
		}
	}
}

func TestDetectAnomalies(t *testing.T) {
	cases := map[string]struct {
		ext  Extraction
		want []Anomaly
	}{
		"consistent": {Extraction{Subtotal: money(1000), Tax: money(210), Total: money(1210),
			Items: []LineItem{{Amount: money(600)}, {Amount: money(400)}}, DocumentDate: "2026-11-01"}, nil},
		"gross items":    {Extraction{Subtotal: money(1000), Tax: money(210), Total: money(1210), Items: []LineItem{{Amount: money(1210)}}}, nil},
		"total mismatch": {Extraction{Subtotal: money(1000), Tax: money(210), Total: money(1300)}, []Anomaly{AnomalyTotalMismatch}},
		"items mismatch": {Extraction{Total: money(1000), Items: []LineItem{{Amount: money(10)}}}, []Anomaly{AnomalyItemsMismatch}},
		"missing total":  {Extraction{}, []Anomaly{AnomalyMissingTotal}},
		"future date":    {Extraction{Total: money(1), DocumentDate: "2027-01-01"}, []Anomaly{AnomalyFutureDate}},
		"currency":       {Extraction{Total: money(1), Tax: &Money{Minor: 1, Currency: "EUR"}}, []Anomaly{AnomalyCurrencyMismatch}},
		"partial":        {Extraction{Total: money(1), Partial: true}, []Anomaly{AnomalyPartialExtraction}},
	}
	for name, c := range cases {
		if got := DetectAnomalies(c.ext, now); !slices.Equal(got, c.want) {
			t.Errorf("%s: got %v want %v", name, got, c.want)
		}
	}
}

func TestBoundedExtraction(t *testing.T) {
	items := make([]LineItem, MaxLineItems+5)
	long := string(make([]byte, 500))
	items[0].Description = long
	b := Extraction{Items: items, Vendor: long}.Bounded()
	if len(b.Items) != MaxLineItems || !b.ItemsTruncated || len(b.Vendor) > MaxTextBytes || len(b.Items[0].Description) > MaxTextBytes {
		t.Fatalf("not bounded: %d items", len(b.Items))
	}
	if len(items[0].Description) != 500 {
		t.Fatal("input mutated")
	}
}

func TestMonthlyReport(t *testing.T) {
	processed := newInvoice(t)
	_ = processed.Queue("v1", "", "evt", now)
	_ = processed.StartProcessing("job", now)
	_ = processed.Complete(Extraction{Total: money(100), DocumentDate: "2026-10-30"}, Classification{Category: CategoryFood, PromptVersion: "v1"}, now)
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
