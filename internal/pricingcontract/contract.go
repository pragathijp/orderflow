// Package pricingcontract contains the shared wire contract for quote requests.
package pricingcontract

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"strings"
)

type QuoteRequest struct {
	OrderID          string      `json:"order_id"`
	PricingAttemptID string      `json:"pricing_attempt_id"`
	Currency         string      `json:"currency"`
	Items            []QuoteItem `json:"items"`
}
type QuoteItem struct {
	LineNumber int64  `json:"line_number"`
	SKU        string `json:"sku"`
	Quantity   int64  `json:"quantity"`
}
type QuoteResponse struct {
	QuoteID          string              `json:"quote_id"`
	OrderID          string              `json:"order_id"`
	PricingAttemptID string              `json:"pricing_attempt_id"`
	Currency         string              `json:"currency"`
	CatalogVersion   string              `json:"catalog_version"`
	Items            []QuoteResponseItem `json:"items"`
	TotalPaise       int64               `json:"total_paise"`
}
type QuoteResponseItem struct {
	LineNumber     int64  `json:"line_number"`
	SKU            string `json:"sku"`
	Quantity       int64  `json:"quantity"`
	UnitPricePaise int64  `json:"unit_price_paise"`
	LineTotalPaise int64  `json:"line_total_paise"`
}
type APIError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

type ErrorEnvelope struct {
	Error APIError `json:"error"`
}

// IdempotencyKey binds a logical attempt to the canonical request. Item order is immaterial.
func IdempotencyKey(request QuoteRequest) (string, error) {
	if request.OrderID == "" || request.PricingAttemptID == "" || request.Currency != "INR" || len(request.Items) == 0 {
		return "", errors.New("invalid pricing request")
	}
	canonical := request
	canonical.Items = append([]QuoteItem(nil), request.Items...)
	sort.Slice(canonical.Items, func(i, j int) bool { return canonical.Items[i].LineNumber < canonical.Items[j].LineNumber })
	b, err := json.Marshal(canonical)
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(b)
	return "pricing-attempt:" + strings.ToLower(request.PricingAttemptID) + ":" + hex.EncodeToString(h[:]), nil
}
