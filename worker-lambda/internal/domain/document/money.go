package document

import (
	"fmt"
	"regexp"
)

type Money struct {
	Minor    int64  `json:"minor"`
	Currency string `json:"currency"`
}

var currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)

func NewMoney(minor int64, currency string) (Money, error) {
	if !currencyPattern.MatchString(currency) {
		return Money{}, fmt.Errorf("%w: currency", ErrInvalid)
	}
	return Money{Minor: minor, Currency: currency}, nil
}

func MinorDigits(currency string) int {
	switch currency {
	case "JPY", "KRW", "CLP", "PYG", "ISK", "VND", "UGX", "XAF", "XOF":
		return 0
	case "BHD", "KWD", "OMR", "JOD", "TND", "LYD", "IQD":
		return 3
	}
	return 2
}
