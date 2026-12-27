package domain

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
)

type OrderState string

const OrderStatePending OrderState = "PENDING"

const (
	EventPricingCompleted  = "pricing.completed"
	EventPricingFailed     = "pricing.failed"
	EventInventoryReserved = "inventory.reserved"
	EventInventoryFailed   = "inventory.failed"
)

type CreateOrderItem struct {
	SKU      string `json:"sku"`
	Quantity int64  `json:"quantity"`
}

type CreateOrder struct {
	CustomerReference string            `json:"customer_reference,omitempty"`
	NotificationEmail string            `json:"notification_email,omitempty"`
	Currency          string            `json:"currency"`
	Items             []CreateOrderItem `json:"items"`
}

type OrderItem struct {
	SKU      string `json:"sku"`
	Quantity int64  `json:"quantity"`
}

type PricingLine struct {
	SKU            string `json:"sku"`
	Quantity       int64  `json:"quantity"`
	UnitPricePaise int64  `json:"unit_price_paise"`
	LineTotalPaise int64  `json:"line_total_paise"`
}

type PricingResult struct {
	ResultID       string        `json:"result_id"`
	QuoteID        string        `json:"quote_id"`
	Currency       string        `json:"currency"`
	CatalogVersion string        `json:"catalog_version"`
	TotalPaise     int64         `json:"total_paise"`
	Lines          []PricingLine `json:"lines"`
}

type AcceptedOrder struct {
	OrderID       string     `json:"order_id"`
	State         OrderState `json:"state"`
	CorrelationID string     `json:"correlation_id"`
}

type Order struct {
	ID               string         `json:"order_id"`
	State            OrderState     `json:"state"`
	Currency         string         `json:"currency"`
	Items            []OrderItem    `json:"items"`
	CreatedAt        time.Time      `json:"created_at"`
	UpdatedAt        time.Time      `json:"updated_at"`
	AggregateVersion int64          `json:"aggregate_version"`
	FailureCode      string         `json:"failure_code,omitempty"`
	Pricing          *PricingResult `json:"pricing,omitempty"`
}

type EventEnvelope struct {
	ID            string          `json:"id"`
	Type          string          `json:"type"`
	SchemaVersion int             `json:"schema_version"`
	OccurredAt    time.Time       `json:"occurred_at"`
	CorrelationID string          `json:"correlation_id"`
	CausationID   *string         `json:"causation_id"`
	Aggregate     EventAggregate  `json:"aggregate"`
	Data          json.RawMessage `json:"data"`
}

type EventAggregate struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	Version int64  `json:"version"`
}

type OrderCreatedData struct {
	OrderID  string            `json:"order_id"`
	Currency string            `json:"currency"`
	Items    []CreateOrderItem `json:"items"`
}

// PricingCompletedData is the durable reference to a persisted quote snapshot.
type PricingCompletedData struct {
	OrderID         string `json:"order_id"`
	PricingResultID string `json:"pricing_result_id"`
	Currency        string `json:"currency"`
	TotalPaise      int64  `json:"total_paise"`
}

// PricingFailedData describes terminal pricing failure; attempt_count is the
// number of actual HTTP request dispatches, not inbox claims.
type PricingFailedData struct {
	OrderID      string `json:"order_id"`
	FailureCode  string `json:"failure_code"`
	Retryable    bool   `json:"retryable"`
	AttemptCount int    `json:"attempt_count"`
}

// NewID returns a cryptographically random UUID v4 without a third-party UUID dependency.
func NewID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", fmt.Errorf("generate UUID: %w", err)
	}
	id[6] = (id[6] & 0x0f) | 0x40
	id[8] = (id[8] & 0x3f) | 0x80
	encoded := make([]byte, 36)
	hex.Encode(encoded[0:8], id[0:4])
	encoded[8] = '-'
	hex.Encode(encoded[9:13], id[4:6])
	encoded[13] = '-'
	hex.Encode(encoded[14:18], id[6:8])
	encoded[18] = '-'
	hex.Encode(encoded[19:23], id[8:10])
	encoded[23] = '-'
	hex.Encode(encoded[24:36], id[10:16])
	return string(encoded), nil
}
