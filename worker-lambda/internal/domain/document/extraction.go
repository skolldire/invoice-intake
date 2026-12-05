package document

import (
	"fmt"
	"slices"
	"time"
)

const (
	MaxLineItems = 50
	MaxTextBytes = 200
)

type LineItem struct {
	Description string `json:"description,omitempty"`
	Quantity    string `json:"quantity,omitempty"`
	Amount      *Money `json:"amount,omitempty"`
}

type Extraction struct {
	Vendor         string             `json:"vendor,omitempty"`
	TaxID          string             `json:"tax_id,omitempty"`
	DocumentNumber string             `json:"document_number,omitempty"`
	DocumentDate   string             `json:"document_date,omitempty"`
	Currency       string             `json:"currency,omitempty"`
	Subtotal       *Money             `json:"subtotal,omitempty"`
	Tax            *Money             `json:"tax,omitempty"`
	Total          *Money             `json:"total,omitempty"`
	Items          []LineItem         `json:"items,omitempty"`
	Confidence     map[string]float64 `json:"confidence,omitempty"`
	Missing        []string           `json:"missing,omitempty"`
	Partial        bool               `json:"partial,omitempty"`
	ItemsTruncated bool               `json:"items_truncated,omitempty"`
}

func (e Extraction) Bounded() Extraction {
	e.Vendor, e.TaxID, e.DocumentNumber = truncate(e.Vendor, MaxTextBytes), truncate(e.TaxID, 64), truncate(e.DocumentNumber, 64)
	if len(e.Items) > MaxLineItems {
		e.Items, e.ItemsTruncated = slices.Clone(e.Items[:MaxLineItems]), true
	} else {
		e.Items = slices.Clone(e.Items)
	}
	for i := range e.Items {
		e.Items[i].Description = truncate(e.Items[i].Description, MaxTextBytes)
		e.Items[i].Quantity = truncate(e.Items[i].Quantity, 32)
	}
	return e
}

type Category string

const (
	CategoryFood      Category = "food"
	CategoryTransport Category = "transport"
	CategoryLodging   Category = "lodging"
	CategoryOffice    Category = "office"
	CategorySoftware  Category = "software"
	CategoryOther     Category = "other"
)

var Categories = []Category{CategoryFood, CategoryTransport, CategoryLodging, CategoryOffice, CategorySoftware, CategoryOther}

func ParseCategory(s string) (Category, error) {
	if slices.Contains(Categories, Category(s)) {
		return Category(s), nil
	}
	return "", fmt.Errorf("%w: category", ErrInvalid)
}

type Anomaly string

const (
	AnomalyMissingTotal         Anomaly = "missing_total"
	AnomalyTotalMismatch        Anomaly = "total_mismatch"
	AnomalyItemsMismatch        Anomaly = "items_mismatch"
	AnomalyCurrencyMismatch     Anomaly = "currency_mismatch"
	AnomalyFutureDate           Anomaly = "future_date"
	AnomalyPartialExtraction    Anomaly = "partial_extraction"
	AnomalyClassificationFailed Anomaly = "classification_failed"
	AnomalyPersonalExpense      Anomaly = "personal_expense_suspected"
	AnomalyUnusualItem          Anomaly = "unusual_item"
	AnomalyVendorUnclear        Anomaly = "vendor_unclear"
)

var ModelAnomalies = []Anomaly{AnomalyPersonalExpense, AnomalyUnusualItem, AnomalyVendorUnclear}

type Classification struct {
	Category         Category  `json:"category"`
	VendorNormalized string    `json:"vendor_normalized,omitempty"`
	Anomalies        []Anomaly `json:"anomalies,omitempty"`
	PromptVersion    string    `json:"prompt_version"`
	Model            string    `json:"model,omitempty"`
	InputTokens      int       `json:"input_tokens,omitempty"`
	OutputTokens     int       `json:"output_tokens,omitempty"`
}

func (c Classification) Validate() error {
	if _, err := ParseCategory(string(c.Category)); err != nil {
		return err
	}
	if len(c.VendorNormalized) > MaxTextBytes || c.PromptVersion == "" {
		return fmt.Errorf("%w: classification", ErrInvalid)
	}
	for _, a := range c.Anomalies {
		if !slices.Contains(ModelAnomalies, a) && a != AnomalyClassificationFailed {
			return fmt.Errorf("%w: anomaly %q", ErrInvalid, a)
		}
	}
	return nil
}

func oneMinorUnitPerItem(items int) int64 { return int64(max(1, items)) }

func DetectAnomalies(e Extraction, now time.Time) []Anomaly {
	var out []Anomaly
	if e.Partial {
		out = append(out, AnomalyPartialExtraction)
	}
	if e.Total == nil {
		out = append(out, AnomalyMissingTotal)
	} else {
		cur := e.Total.Currency
		if (e.Subtotal != nil && e.Subtotal.Currency != cur) || (e.Tax != nil && e.Tax.Currency != cur) {
			out = append(out, AnomalyCurrencyMismatch)
		} else if e.Subtotal != nil && e.Tax != nil && abs(e.Subtotal.Minor+e.Tax.Minor-e.Total.Minor) > 1 {
			out = append(out, AnomalyTotalMismatch)
		}
		if sum, n, ok := itemsSum(e.Items, cur); ok && !e.ItemsTruncated && !itemsMatchNetOrGross(sum, n, e) {
			out = append(out, AnomalyItemsMismatch)
		}
	}
	if d, err := time.Parse(time.DateOnly, e.DocumentDate); err == nil && d.After(now.UTC().Add(24*time.Hour)) {
		out = append(out, AnomalyFutureDate)
	}
	return out
}

func itemsMatchNetOrGross(sum int64, items int, e Extraction) bool {
	matchesNet := e.Subtotal != nil && abs(sum-e.Subtotal.Minor) <= oneMinorUnitPerItem(items)
	return matchesNet || abs(sum-e.Total.Minor) <= oneMinorUnitPerItem(items)
}

func itemsSum(items []LineItem, currency string) (int64, int, bool) {
	var sum int64
	n := 0
	for _, it := range items {
		if it.Amount == nil {
			continue
		}
		if it.Amount.Currency != currency {
			return 0, 0, false
		}
		sum += it.Amount.Minor
		n++
	}
	return sum, n, n > 0
}

func abs(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

func mergeAnomalies(lists ...[]Anomaly) []Anomaly {
	var out []Anomaly
	for _, l := range lists {
		for _, a := range l {
			if !slices.Contains(out, a) {
				out = append(out, a)
			}
		}
	}
	return out
}
