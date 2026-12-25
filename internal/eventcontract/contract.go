// Package eventcontract validates and serializes the stable Kafka event envelope.
package eventcontract

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"

	"github.com/pragathijp/orderflow/internal/domain"
)

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89aAbB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$`)

const MaxEventBytes = 1 << 20

func Marshal(event domain.EventEnvelope) ([]byte, error) {
	if err := Validate(event); err != nil {
		return nil, err
	}
	event.OccurredAt = event.OccurredAt.UTC()
	encoded, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("encode event envelope: %w", err)
	}
	if len(encoded) > MaxEventBytes {
		return nil, fmt.Errorf("event envelope exceeds %d bytes", MaxEventBytes)
	}
	return encoded, nil
}

func Unmarshal(encoded []byte) (domain.EventEnvelope, error) {
	var event domain.EventEnvelope
	if len(encoded) > MaxEventBytes {
		return event, fmt.Errorf("event envelope exceeds %d bytes", MaxEventBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	if err := decoder.Decode(&event); err != nil {
		return event, fmt.Errorf("decode event envelope: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return event, errors.New("decode event envelope: trailing JSON value")
	}
	if err := Validate(event); err != nil {
		return event, err
	}
	return event, nil
}

func Validate(event domain.EventEnvelope) error {
	if !validUUID(event.ID) || !validUUID(event.CorrelationID) {
		return errors.New("event id and correlation_id must be UUIDs")
	}
	if event.CausationID != nil && !validUUID(*event.CausationID) {
		return errors.New("causation_id must be a UUID when present")
	}
	if strings.TrimSpace(event.Type) == "" || event.SchemaVersion != 1 {
		return errors.New("event type is required and schema_version must be 1")
	}
	if event.OccurredAt.IsZero() {
		return errors.New("occurred_at is required")
	}
	if event.Aggregate.Type == "" || !validUUID(event.Aggregate.ID) || event.Aggregate.Version < 1 {
		return errors.New("aggregate type, UUID id, and positive version are required")
	}
	trimmed := bytes.TrimSpace(event.Data)
	if len(event.Data) > MaxEventBytes || len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
		return errors.New("event data must be a JSON object")
	}
	if event.Type == "order.created" {
		var data domain.OrderCreatedData
		if err := json.Unmarshal(trimmed, &data); err != nil {
			return fmt.Errorf("decode order.created data: %w", err)
		}
		if !validUUID(data.OrderID) || data.OrderID != event.Aggregate.ID {
			return errors.New("order.created data order_id must match aggregate id")
		}
		if len(data.Currency) != 3 || strings.ToUpper(data.Currency) != data.Currency {
			return errors.New("order.created currency must be three uppercase letters")
		}
		for _, r := range data.Currency {
			if r < 'A' || r > 'Z' {
				return errors.New("order.created currency must be three uppercase letters")
			}
		}
		if len(data.Items) == 0 || len(data.Items) > 100 {
			return errors.New("order.created must contain 1 to 100 items")
		}
		for _, item := range data.Items {
			if strings.TrimSpace(item.SKU) == "" || len(item.SKU) > 100 || item.Quantity <= 0 {
				return errors.New("order.created items require a bounded sku and positive quantity")
			}
		}
	}
	if event.Type == domain.EventPricingCompleted {
		var data domain.PricingCompletedData
		if err := json.Unmarshal(trimmed, &data); err != nil {
			return fmt.Errorf("decode pricing.completed data: %w", err)
		}
		if !validUUID(data.OrderID) || data.OrderID != event.Aggregate.ID || !validUUID(data.PricingResultID) || data.Currency != "INR" || data.TotalPaise <= 0 {
			return errors.New("pricing.completed requires matching order id, pricing result UUID, INR and positive total_paise")
		}
	}
	if event.Type == domain.EventPricingFailed {
		var data domain.PricingFailedData
		if err := json.Unmarshal(trimmed, &data); err != nil {
			return fmt.Errorf("decode pricing.failed data: %w", err)
		}
		if !validUUID(data.OrderID) || data.OrderID != event.Aggregate.ID || strings.TrimSpace(data.FailureCode) == "" || len(data.FailureCode) > 100 || data.AttemptCount < 0 {
			return errors.New("pricing.failed requires matching order id, bounded failure_code and nonnegative attempt_count")
		}
	}
	if event.Type == domain.EventInventoryReserved {
		var data domain.InventoryReservedData
		if err := json.Unmarshal(trimmed, &data); err != nil {
			return fmt.Errorf("decode inventory.reserved data: %w", err)
		}
		if !validUUID(data.OrderID) || data.OrderID != event.Aggregate.ID || !validUUID(data.ReservationAttemptID) || event.Aggregate.Version != 5 {
			return errors.New("inventory.reserved requires matching order id, reservation attempt UUID and aggregate version 5")
		}
	}
	if event.Type == domain.EventInventoryFailed {
		var data domain.InventoryFailedData
		if err := json.Unmarshal(trimmed, &data); err != nil {
			return fmt.Errorf("decode inventory.failed data: %w", err)
		}
		if !validUUID(data.OrderID) || data.OrderID != event.Aggregate.ID || !validUUID(data.ReservationAttemptID) || event.Aggregate.Version != 4 || data.FailureCode != "insufficient_stock" {
			return errors.New("inventory.failed requires matching order id, reservation attempt UUID, aggregate version 4 and insufficient_stock failure code")
		}
	}
	return nil
}

func validUUID(value string) bool {
	if !uuidPattern.MatchString(value) {
		return false
	}
	compact := strings.ReplaceAll(value, "-", "")
	_, err := hex.DecodeString(compact)
	return err == nil
}
