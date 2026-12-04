package eventcontract

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/pragathijp/orderflow/internal/domain"
)

const orderID = "3d598f9f-4f7c-42bd-8e69-25302e21f430"
const eventID = "163fc09c-a65d-4eeb-a333-6835bc00abcb"

func validEvent() domain.EventEnvelope {
	data, _ := json.Marshal(domain.OrderCreatedData{OrderID: orderID, Currency: "USD", Items: []domain.CreateOrderItem{{SKU: "SKU-1", Quantity: 2}}})
	return domain.EventEnvelope{ID: eventID, Type: "order.created", SchemaVersion: 1, OccurredAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), CorrelationID: "4328cd35-caa2-4bc1-8b57-065e4c75c9d8", Aggregate: domain.EventAggregate{Type: "order", ID: orderID, Version: 1}, Data: data}
}
func TestMarshalAndUnmarshal(t *testing.T) {
	encoded, err := Marshal(validEvent())
	if err != nil {
		t.Fatal(err)
	}
	event, err := Unmarshal(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if event.ID != eventID || event.Aggregate.ID != orderID {
		t.Fatalf("unexpected decoded event: %#v", event)
	}
}
func TestRejectsInvalidEvents(t *testing.T) {
	tests := map[string]func(*domain.EventEnvelope){"unsupported schema": func(e *domain.EventEnvelope) { e.SchemaVersion = 2 }, "mismatched order": func(e *domain.EventEnvelope) {
		e.Data = json.RawMessage(`{"order_id":"c9554e2a-e25c-4ba4-a797-ef12032e201d","currency":"USD","items":[{"sku":"x","quantity":1}]}`)
	}, "invalid ID": func(e *domain.EventEnvelope) { e.ID = "bad" }}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			event := validEvent()
			mutate(&event)
			if _, err := Marshal(event); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestRejectsOversizedEnvelope(t *testing.T) {
	if _, err := Unmarshal([]byte(strings.Repeat(" ", MaxEventBytes+1))); err == nil {
		t.Fatal("expected oversized envelope to be rejected before decoding")
	}
	event := validEvent()
	event.Data = json.RawMessage(`{"padding":"` + strings.Repeat("x", MaxEventBytes) + `"}`)
	if _, err := Marshal(event); err == nil {
		t.Fatal("expected oversized event data to be rejected")
	}
}
