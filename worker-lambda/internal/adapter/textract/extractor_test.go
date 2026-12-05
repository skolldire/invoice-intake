package textract

import (
	"context"
	"errors"
	"testing"

	"github.com/skolldire/invoice-intake/worker-lambda/internal/application/port"
)

func TestParseAmount(t *testing.T) {
	cases := []struct {
		text   string
		digits int
		want   int64
		ok     bool
	}{
		{"$1,234.56", 2, 123456, true},
		{"1.234,56 €", 2, 123456, true},
		{"12.5", 2, 1250, true},
		{"1,234", 2, 123400, true},
		{"1,234,567", 2, 123456700, true},
		{"(12.00)", 2, -1200, true},
		{"0.125", 3, 125, true},
		{"1500", 0, 1500, true},
		{"12.345", 2, 1234500, true},
		{"12.3456", 2, 0, false},
		{"n/a", 2, 0, false},
	}
	for _, c := range cases {
		got, ok := ParseAmount(c.text, c.digits)
		if got != c.want || ok != c.ok {
			t.Errorf("ParseAmount(%q) = %d, %v; want %d, %v", c.text, got, ok, c.want, c.ok)
		}
	}
}

func extractor(doc string, pending int) (*Extractor, *FakeAPI) {
	api := &FakeAPI{PendingPolls: pending, Read: func(context.Context, string, string) ([]byte, error) { return []byte(doc), nil }}
	return New(api, Config{PageSize: 10, DayFirst: true}), api
}

func TestCollectInvoiceAcrossPages(t *testing.T) {
	ctx := context.Background()
	e, _ := extractor("%PDF- invoice", 1)
	job, err := e.Start(ctx, port.ExtractionSource{Key: "k", VersionID: "v", Token: "tok"})
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := e.Start(ctx, port.ExtractionSource{Key: "k", VersionID: "v", Token: "tok"}); again != job {
		t.Fatalf("same token returned a new job %q", again)
	}
	if _, err := e.Collect(ctx, job); !errors.Is(err, port.ErrExtractionPending) {
		t.Fatalf("first poll: %v", err)
	}
	ext, err := e.Collect(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	if ext.Vendor != "Northwind Cloud Services LLC" || ext.DocumentNumber != "NW-2026-1103" || ext.DocumentDate != "2026-11-03" ||
		ext.Total.Minor != 108000 || ext.Subtotal.Minor != 100000 || ext.Tax.Minor != 8000 || len(ext.Items) != 3 || ext.Confidence["total"] < 99 {
		t.Fatalf("unexpected extraction %+v", ext)
	}
}

func TestCollectDayFirstEuroDocument(t *testing.T) {
	ctx := context.Background()
	e, _ := extractor("%PDF- RECEIPT", 0)
	job, _ := e.Start(ctx, port.ExtractionSource{Key: "k", VersionID: "v", Token: "r"})
	ext, err := e.Collect(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	if ext.Currency != "EUR" || ext.Total.Minor != 2310 || ext.DocumentDate != "2026-11-14" || ext.Subtotal != nil || ext.TaxID != "" {
		t.Fatalf("unexpected extraction %+v", ext)
	}
	for _, want := range []string{"subtotal", "tax_id", "document_number"} {
		found := false
		for _, m := range ext.Missing {
			found = found || m == want
		}
		if !found {
			t.Errorf("%s not reported missing: %v", want, ext.Missing)
		}
	}
}

func TestCollectUnknownJobFails(t *testing.T) {
	e, _ := extractor("", 0)
	if _, err := e.Collect(context.Background(), "nope"); err == nil {
		t.Fatal("unknown job accepted")
	}
}
