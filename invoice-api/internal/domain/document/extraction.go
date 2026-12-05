package document

import (
	"fmt"
	"slices"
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
