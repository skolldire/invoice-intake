package invoice

import (
	"cmp"
	"fmt"
	"slices"
	"time"
)

// Month is a calendar month in YYYY-MM form.
type Month string

// ParseMonth validates a YYYY-MM month.
func ParseMonth(s string) (Month, error) {
	if _, err := time.Parse("2006-01", s); err != nil {
		return "", fmt.Errorf("%w: month", ErrInvalid)
	}
	return Month(s), nil
}

// MonthOf returns the month of a YYYY-MM-DD date.
func MonthOf(date string) Month { return Month(date[:7]) }

// MonthlyDelta is the contribution of one terminal invoice to its month's totals.
// It is applied once, in the same transaction as the terminal state.
type MonthlyDelta struct {
	Month    Month    `json:"month"`
	Outcome  Status   `json:"outcome"`
	Currency string   `json:"currency,omitempty"`
	Category Category `json:"category,omitempty"`
	Count    int64    `json:"count"`
	Minor    int64    `json:"minor"`
}

// Bucket identifies the totals row a delta is added to.
func (d MonthlyDelta) Bucket() string {
	return string(d.Outcome) + "#" + d.Currency + "#" + string(d.Category)
}

// MonthlyDelta derives the totals contribution of a terminal invoice.
func (i Invoice) MonthlyDelta() (MonthlyDelta, bool) {
	if !i.Status.Terminal() {
		return MonthlyDelta{}, false
	}
	date, _ := i.Date()
	d := MonthlyDelta{Month: MonthOf(date), Outcome: i.Status, Count: 1}
	if i.Status == StatusProcessed && i.Extraction != nil && i.Extraction.Total != nil {
		d.Currency, d.Minor = i.Extraction.Total.Currency, i.Extraction.Total.Minor
		d.Category = i.Classification.Category
	}
	return d, true
}

// CurrencyTotal sums processed documents of one currency. Currencies are never converted.
type CurrencyTotal struct {
	Currency   string             `json:"currency"`
	Count      int64              `json:"count"`
	TotalMinor int64              `json:"total_minor"`
	ByCategory map[Category]int64 `json:"by_category"`
}

// MonthlyReport aggregates processed documents by currency and category.
type MonthlyReport struct {
	Month        Month           `json:"month"`
	Currencies   []CurrencyTotal `json:"currencies"`
	WithoutTotal int64           `json:"without_total"`
	Failed       int64           `json:"failed"`
}

// BuildMonthlyReport folds the month's totals rows into a report.
func BuildMonthlyReport(month Month, rows []MonthlyDelta) MonthlyReport {
	r := MonthlyReport{Month: month, Currencies: []CurrencyTotal{}}
	index := map[string]int{}
	for _, d := range rows {
		switch {
		case d.Outcome == StatusFailed:
			r.Failed += d.Count
		case d.Currency == "":
			r.WithoutTotal += d.Count
		default:
			i, ok := index[d.Currency]
			if !ok {
				i = len(r.Currencies)
				index[d.Currency] = i
				r.Currencies = append(r.Currencies, CurrencyTotal{Currency: d.Currency, ByCategory: map[Category]int64{}})
			}
			c := &r.Currencies[i]
			c.Count += d.Count
			c.TotalMinor += d.Minor
			c.ByCategory[d.Category] += d.Minor
		}
	}
	slices.SortFunc(r.Currencies, func(a, b CurrencyTotal) int { return cmp.Compare(a.Currency, b.Currency) })
	return r
}
