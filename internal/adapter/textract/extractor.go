// Package textract implements port.Extractor with asynchronous Textract
// expense analysis and maps its text fields to domain values.
package textract

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/skolldire/go-engine/aws/core"
	"github.com/skolldire/go-engine/aws/textract"
	"github.com/skolldire/invoice-intake/internal/application/port"
	"github.com/skolldire/invoice-intake/internal/domain/invoice"
)

// API is the subset of textract.Client the extractor uses. FakeAPI implements it locally.
type API interface {
	StartExpenseAnalysis(ctx context.Context, src textract.ExpenseSource) (string, error)
	GetExpenseAnalysis(ctx context.Context, id, cursor string, limit int32) (textract.ExpensePage, error)
}

// Config controls pagination and how ambiguous dates are read.
type Config struct {
	PageSize int32 `mapstructure:"page_size"`
	// DayFirst reads 03/11/2026 as 3 November; otherwise as March 11.
	DayFirst bool `mapstructure:"day_first"`
	// DefaultCurrency applies when the document shows no currency; empty leaves amounts unset.
	DefaultCurrency string `mapstructure:"default_currency"`
}

// Extractor starts jobs and collects every result page.
type Extractor struct {
	api API
	cfg Config
}

// New wires the extractor.
func New(api API, cfg Config) *Extractor { return &Extractor{api, cfg} }

// Start schedules analysis of an exact object version with a stable token.
func (e *Extractor) Start(ctx context.Context, src port.ExtractionSource) (string, error) {
	id, err := e.api.StartExpenseAnalysis(ctx, textract.ExpenseSource{Key: src.Key, VersionID: src.VersionID, ClientToken: src.Token})
	if errors.Is(err, textract.ErrInvalidDocument) {
		return "", fmt.Errorf("%w: %w", port.ErrInvalidDocument, err)
	}
	return id, err
}

// Collect reads all pages. IN_PROGRESS is pending; FAILED and expired or
// unknown jobs are failures; PARTIAL_SUCCESS keeps the data and flags it.
func (e *Extractor) Collect(ctx context.Context, jobID string) (invoice.Extraction, error) {
	var docs []textract.Invoice
	partial, cursor := false, ""
	for {
		page, err := e.api.GetExpenseAnalysis(ctx, jobID, cursor, e.cfg.PageSize)
		if errors.Is(err, core.ErrNotFound) || errors.Is(err, core.ErrInvalidInput) {
			return invoice.Extraction{}, fmt.Errorf("%w: job expired or unknown: %w", port.ErrExtractionFailed, err)
		}
		if err != nil {
			return invoice.Extraction{}, err
		}
		switch page.Status {
		case textract.InProgress:
			return invoice.Extraction{}, port.ErrExtractionPending
		case textract.Failed:
			return invoice.Extraction{}, port.ErrExtractionFailed
		case textract.PartialSuccess:
			partial = true
		}
		docs = append(docs, page.Invoices...)
		if page.Next == "" {
			break
		}
		cursor = page.Next
	}
	if len(docs) == 0 {
		return invoice.Extraction{}, fmt.Errorf("%w: no expense document detected", port.ErrExtractionFailed)
	}
	ext := e.mapDocument(merge(docs))
	ext.Partial = partial
	return ext, nil
}

// merge folds the pages of the first detected document; line items may span pages.
func merge(docs []textract.Invoice) textract.Invoice {
	first := docs[0]
	for _, d := range docs[1:] {
		if d.Index == first.Index {
			first.Items = append(first.Items, d.Items...)
		}
	}
	return first
}

func (e *Extractor) mapDocument(d textract.Invoice) invoice.Extraction {
	ext := invoice.Extraction{Vendor: strings.TrimSpace(d.Supplier), TaxID: strings.TrimSpace(d.TaxID), Confidence: map[string]float64{}}
	currency := firstNonEmpty(d.Currency, amountCurrency(d.Total), e.cfg.DefaultCurrency)
	ext.Currency = currency
	for _, f := range d.Fields {
		name := fieldNames[f.Type]
		if name == "" {
			continue
		}
		if f.Type == "INVOICE_RECEIPT_ID" && ext.DocumentNumber == "" {
			ext.DocumentNumber = strings.TrimSpace(f.Text)
		}
		if f.Confidence != nil {
			ext.Confidence[name] = float64(*f.Confidence)
		}
	}
	if date, ok := parseDate(d.Date, e.cfg.DayFirst); ok {
		ext.DocumentDate = date
	}
	ext.Subtotal, ext.Tax, ext.Total = toMoney(d.Subtotal, currency), toMoney(d.Tax, currency), toMoney(d.Total, currency)
	for _, it := range d.Items {
		price := it.Price
		if price == nil {
			price = it.UnitPrice
		}
		ext.Items = append(ext.Items, invoice.LineItem{Description: strings.TrimSpace(firstNonEmpty(it.Description, it.Text)), Quantity: it.Quantity, Amount: toMoney(price, currency)})
	}
	for name, missing := range map[string]bool{"vendor": ext.Vendor == "", "tax_id": ext.TaxID == "", "document_number": ext.DocumentNumber == "",
		"document_date": ext.DocumentDate == "", "currency": currency == "", "subtotal": ext.Subtotal == nil, "tax": ext.Tax == nil, "total": ext.Total == nil} {
		if missing {
			ext.Missing = append(ext.Missing, name)
		}
	}
	if len(ext.Confidence) == 0 {
		ext.Confidence = nil
	}
	return ext
}

var fieldNames = map[string]string{"VENDOR_NAME": "vendor", "INVOICE_RECEIPT_ID": "document_number", "INVOICE_RECEIPT_DATE": "document_date",
	"TOTAL": "total", "SUBTOTAL": "subtotal", "TAX": "tax", "TAX_PAYER_ID": "tax_id"}

func amountCurrency(a *textract.Amount) string {
	if a == nil {
		return ""
	}
	return a.Currency
}

func toMoney(a *textract.Amount, fallback string) *invoice.Money {
	if a == nil {
		return nil
	}
	currency := strings.ToUpper(firstNonEmpty(a.Currency, fallback))
	minor, ok := ParseAmount(a.Text, invoice.MinorDigits(currency))
	if !ok {
		return nil
	}
	m, err := invoice.NewMoney(minor, currency)
	if err != nil {
		return nil
	}
	return &m
}

var amountChars = regexp.MustCompile(`[^0-9.,]`)

// ParseAmount reads printed amounts such as "$1,234.56", "1.234,56 €" or "(12)".
// The last separator is decimal when the other separator appears before it, or
// when it appears once and is not followed by exactly three digits. So "1,234"
// reads as one thousand, unless the currency has three minor digits.
func ParseAmount(text string, digits int) (int64, bool) {
	neg := strings.Contains(text, "-") || strings.Contains(text, "(")
	s := amountChars.ReplaceAllString(text, "")
	whole, frac := s, ""
	if i := strings.LastIndexAny(s, ".,"); i >= 0 {
		sep, tail := s[i], s[i+1:]
		other := byte('.')
		if sep == '.' {
			other = ','
		}
		if strings.IndexByte(s[:i], other) >= 0 || (strings.Count(s, string(sep)) == 1 && (len(tail) != 3 || digits == 3)) {
			whole, frac = s[:i], tail
		}
	}
	whole = strings.NewReplacer(".", "", ",", "").Replace(whole)
	if len(frac) > digits || whole+frac == "" {
		return 0, false
	}
	v, err := strconv.ParseInt(whole+frac+strings.Repeat("0", digits-len(frac)), 10, 64)
	if err != nil {
		return 0, false
	}
	if neg {
		v = -v
	}
	return v, true
}

func parseDate(text string, dayFirst bool) (string, bool) {
	text = strings.TrimSpace(text)
	layouts := []string{"2006-01-02", "January 2, 2006", "Jan 2, 2006", "2 January 2006", "2 Jan 2006", "02-Jan-2006"}
	if dayFirst {
		layouts = append(layouts, "02/01/2006", "2/1/2006", "02.01.2006", "02-01-2006")
	} else {
		layouts = append(layouts, "01/02/2006", "1/2/2006")
	}
	for _, l := range layouts {
		if t, err := time.Parse(l, text); err == nil {
			return t.Format(time.DateOnly), true
		}
	}
	return "", false
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
