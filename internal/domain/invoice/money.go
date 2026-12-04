package invoice

import (
	"fmt"
	"regexp"
)

// Money is an amount in integer minor units of an ISO 4217 currency.
type Money struct {
	Minor    int64  `json:"minor"`
	Currency string `json:"currency"`
}

var currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)

// NewMoney validates the currency code.
func NewMoney(minor int64, currency string) (Money, error) {
	if !currencyPattern.MatchString(currency) {
		return Money{}, fmt.Errorf("%w: currency", ErrInvalid)
	}
	return Money{Minor: minor, Currency: currency}, nil
}

// MinorDigits returns the ISO 4217 minor unit exponent of a currency.
// shortcut: lists the common non-2 exponents only; load the full ISO 4217 table if more currencies appear.
func MinorDigits(currency string) int {
	switch currency {
	case "JPY", "KRW", "CLP", "PYG", "ISK", "VND", "UGX", "XAF", "XOF":
		return 0
	case "BHD", "KWD", "OMR", "JOD", "TND", "LYD", "IQD":
		return 3
	}
	return 2
}
