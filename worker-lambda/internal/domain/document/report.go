package document

type Month string

func MonthOf(date string) Month { return Month(date[:7]) }

type MonthlyDelta struct {
	Month    Month    `json:"month"`
	Outcome  Status   `json:"outcome"`
	Currency string   `json:"currency,omitempty"`
	Category Category `json:"category,omitempty"`
	Count    int64    `json:"count"`
	Minor    int64    `json:"minor"`
}

func (d MonthlyDelta) Bucket() string {
	return string(d.Outcome) + "#" + d.Currency + "#" + string(d.Category)
}

func (i ExpenseDocument) MonthlyDelta() (MonthlyDelta, bool) {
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
