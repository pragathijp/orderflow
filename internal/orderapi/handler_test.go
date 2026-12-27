package orderapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
)

type memoryEntry struct {
	hash     []byte
	accepted domain.AcceptedOrder
}

type memoryStore struct {
	mu       sync.Mutex
	byKey    map[string]memoryEntry
	byID     map[string]domain.Order
	failWith error
}

func newMemoryStore() *memoryStore {
	return &memoryStore{byKey: make(map[string]memoryEntry), byID: make(map[string]domain.Order)}
}

func (s *memoryStore) AcceptOrder(_ context.Context, key string, request domain.CreateOrder, requestHash []byte) (domain.AcceptedOrder, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failWith != nil {
		return domain.AcceptedOrder{}, s.failWith
	}
	if existing, ok := s.byKey[key]; ok {
		if !bytes.Equal(existing.hash, requestHash) {
			return domain.AcceptedOrder{}, postgres.ErrIdempotencyConflict
		}
		return existing.accepted, nil
	}
	id, err := domain.NewID()
	if err != nil {
		return domain.AcceptedOrder{}, err
	}
	corr, err := domain.NewID()
	if err != nil {
		return domain.AcceptedOrder{}, err
	}
	accepted := domain.AcceptedOrder{OrderID: id, State: domain.OrderStatePending, CorrelationID: corr}
	now := time.Now().UTC()
	items := make([]domain.OrderItem, len(request.Items))
	for i, item := range request.Items {
		items[i] = domain.OrderItem{SKU: item.SKU, Quantity: item.Quantity}
	}
	s.byKey[key] = memoryEntry{hash: append([]byte(nil), requestHash...), accepted: accepted}
	s.byID[id] = domain.Order{ID: id, State: accepted.State, Currency: request.Currency, Items: items, CreatedAt: now, UpdatedAt: now, AggregateVersion: 1}
	return accepted, nil
}

func (s *memoryStore) GetOrder(_ context.Context, id string) (domain.Order, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failWith != nil {
		return domain.Order{}, s.failWith
	}
	order, ok := s.byID[id]
	if !ok {
		return domain.Order{}, postgres.ErrNotFound
	}
	return order, nil
}

func TestCreateOrderValidation(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		key        string
		wantStatus int
	}{
		{name: "invalid JSON", body: `{`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "missing idempotency key", body: `{"currency":"INR","items":[{"sku":"A","quantity":1}]}`, wantStatus: http.StatusBadRequest},
		{name: "non-positive quantity", body: `{"currency":"INR","items":[{"sku":"A","quantity":0}]}`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "unsupported currency", body: `{"currency":"USD","items":[{"sku":"A","quantity":1}]}`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "unknown JSON field", body: `{"currency":"INR","items":[{"sku":"A","quantity":1}],"price":1}`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "extra JSON value", body: `{"currency":"INR","items":[{"sku":"A","quantity":1}]} {}`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "invalid notification email", body: `{"notification_email":"not-an-email","currency":"INR","items":[{"sku":"A","quantity":1}]}`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "display name notification email", body: `{"notification_email":"Buyer <buyer@example.com>","currency":"INR","items":[{"sku":"A","quantity":1}]}`, key: "key", wantStatus: http.StatusBadRequest},
		{name: "valid notification email", body: `{"notification_email":"Buyer@EXAMPLE.COM","currency":"INR","items":[{"sku":"A","quantity":1}]}`, key: "key", wantStatus: http.StatusAccepted},
		{name: "omitted notification email stays valid", body: `{"customer_reference":"cust-7","currency":"INR","items":[{"sku":"A","quantity":1}]}`, key: "key", wantStatus: http.StatusAccepted},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodPost, "/v1/orders", strings.NewReader(test.body))
			if test.key != "" {
				request.Header.Set("Idempotency-Key", test.key)
			}
			NewHandler(newMemoryStore()).ServeHTTP(recorder, request)
			if recorder.Code != test.wantStatus {
				t.Fatalf("status = %d, want %d; body=%s", recorder.Code, test.wantStatus, recorder.Body.String())
			}
		})
	}
}

func TestCreateOrderIdempotencyAndStatus(t *testing.T) {
	store := newMemoryStore()
	handler := NewHandler(store)
	first := postOrder(handler, "order-1", `{"customer_reference":"cust-7","currency":"inr","items":[{"sku":"SKU-1","quantity":2}]}`)
	if first.Code != http.StatusAccepted {
		t.Fatalf("first POST status = %d, want 202; body=%s", first.Code, first.Body.String())
	}
	var accepted domain.AcceptedOrder
	if err := json.Unmarshal(first.Body.Bytes(), &accepted); err != nil {
		t.Fatal(err)
	}
	if accepted.OrderID == "" || accepted.CorrelationID == "" || accepted.State != domain.OrderStatePending {
		t.Fatalf("unexpected accepted response: %#v", accepted)
	}
	if got := first.Header().Get("Location"); got != "/v1/orders/"+accepted.OrderID {
		t.Fatalf("Location = %q", got)
	}

	replay := postOrder(handler, "order-1", `{"customer_reference":"cust-7","currency":"INR","items":[{"sku":"SKU-1","quantity":2}]}`)
	if replay.Code != http.StatusAccepted {
		t.Fatalf("replay status = %d, want 202", replay.Code)
	}
	var replayed domain.AcceptedOrder
	if err := json.Unmarshal(replay.Body.Bytes(), &replayed); err != nil {
		t.Fatal(err)
	}
	if replayed != accepted {
		t.Fatalf("replay response = %#v, want original %#v", replayed, accepted)
	}

	conflict := postOrder(handler, "order-1", `{"customer_reference":"cust-7","currency":"INR","items":[{"sku":"SKU-1","quantity":3}]}`)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("different payload status = %d, want 409", conflict.Code)
	}

	get := httptest.NewRecorder()
	handler.ServeHTTP(get, httptest.NewRequest(http.MethodGet, "/v1/orders/"+accepted.OrderID, nil))
	if get.Code != http.StatusOK {
		t.Fatalf("GET status = %d, want 200; body=%s", get.Code, get.Body.String())
	}
	var order domain.Order
	if err := json.Unmarshal(get.Body.Bytes(), &order); err != nil {
		t.Fatal(err)
	}
	if order.ID != accepted.OrderID || order.Currency != "INR" || len(order.Items) != 1 || order.AggregateVersion != 1 {
		t.Fatalf("unexpected order response: %#v", order)
	}
}

func TestGetUnknownOrderAndInvalidID(t *testing.T) {
	handler := NewHandler(newMemoryStore())
	unknown := httptest.NewRecorder()
	handler.ServeHTTP(unknown, httptest.NewRequest(http.MethodGet, "/v1/orders/11111111-1111-4111-8111-111111111111", nil))
	if unknown.Code != http.StatusNotFound {
		t.Fatalf("unknown order status = %d, want 404", unknown.Code)
	}
	invalid := httptest.NewRecorder()
	handler.ServeHTTP(invalid, httptest.NewRequest(http.MethodGet, "/v1/orders/not-a-uuid", nil))
	if invalid.Code != http.StatusBadRequest {
		t.Fatalf("invalid ID status = %d, want 400", invalid.Code)
	}
}

func TestGetOrderIncludesPersistedPricingAndOmitsPricingBeforeFailure(t *testing.T) {
	store := newMemoryStore()
	handler := NewHandler(store)
	for _, lifecycle := range []struct {
		name    string
		state   domain.OrderState
		version int64
		failure string
		pricing *domain.PricingResult
	}{
		{name: "pending", state: domain.OrderState("PENDING"), version: 1},
		{name: "pricing", state: domain.OrderState("PRICING"), version: 2},
		{name: "failed", state: domain.OrderState("FAILED"), version: 3, failure: postgres.PricingFailureUnknownSKU},
		{name: "priced", state: domain.OrderState("PRICED"), version: 3, pricing: &domain.PricingResult{
			ResultID: "11111111-1111-4111-8111-111111111112", QuoteID: "quote-test",
			Currency: "INR", CatalogVersion: "catalog-v1",
			TotalPaise: 9223372036854775807,
			Lines: []domain.PricingLine{{
				SKU: "SAMPLE-MUG-001", Quantity: 1,
				UnitPricePaise: 9223372036854775807, LineTotalPaise: 9223372036854775807,
			}},
		}},
	} {
		t.Run(lifecycle.name, func(t *testing.T) {
			orderID, err := domain.NewID()
			if err != nil {
				t.Fatal(err)
			}
			store.byID[orderID] = domain.Order{
				ID: orderID, State: lifecycle.state, Currency: "INR",
				Items:     []domain.OrderItem{{SKU: "SAMPLE-MUG-001", Quantity: 1}},
				CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
				AggregateVersion: lifecycle.version, FailureCode: lifecycle.failure,
				Pricing: lifecycle.pricing,
			}
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/v1/orders/"+orderID, nil))
			if recorder.Code != http.StatusOK {
				t.Fatalf("GET status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
			}
			var response map[string]json.RawMessage
			if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
				t.Fatal(err)
			}
			if lifecycle.state == domain.OrderState("PRICED") {
				var pricing domain.PricingResult
				if err := json.Unmarshal(response["pricing"], &pricing); err != nil {
					t.Fatal(err)
				}
				if pricing.TotalPaise != 9223372036854775807 ||
					len(pricing.Lines) != 1 ||
					pricing.Lines[0].UnitPricePaise != 9223372036854775807 ||
					pricing.Lines[0].LineTotalPaise != 9223372036854775807 {
					t.Fatalf("large integer paise was not preserved: %#v", pricing)
				}
			} else if _, exists := response["pricing"]; exists {
				t.Fatalf("%s order exposed pricing: %s", lifecycle.name, recorder.Body.String())
			}
			if lifecycle.state == domain.OrderState("FAILED") {
				var failure struct {
					FailureCode string `json:"failure_code"`
				}
				if err := json.Unmarshal(recorder.Body.Bytes(), &failure); err != nil {
					t.Fatal(err)
				}
				if failure.FailureCode != postgres.PricingFailureUnknownSKU {
					t.Fatalf("failed order loss failure_code: %s", recorder.Body.String())
				}
			}
		})
	}
}

func TestDatabaseFailureDoesNotAcceptOrder(t *testing.T) {
	store := newMemoryStore()
	store.failWith = errors.New("database connection refused")
	recorder := postOrder(NewHandler(store), "db-failure", `{"currency":"INR","items":[{"sku":"A","quantity":1}]}`)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", recorder.Code)
	}
	if strings.Contains(recorder.Body.String(), "database connection refused") || strings.Contains(recorder.Body.String(), "order_id") {
		t.Fatalf("response leaked internal error or claimed acceptance: %s", recorder.Body.String())
	}
}

func TestCreateOrderTooManyLines(t *testing.T) {
	items := make([]domain.CreateOrderItem, maxOrderLines+1)
	for i := range items {
		items[i] = domain.CreateOrderItem{SKU: fmt.Sprintf("sku-%d", i), Quantity: 1}
	}
	body, err := json.Marshal(domain.CreateOrder{Currency: "INR", Items: items})
	if err != nil {
		t.Fatal(err)
	}
	recorder := postOrder(NewHandler(newMemoryStore()), "too-many", string(body))
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", recorder.Code)
	}
}

func TestCreateOrderRequestBodyLimit(t *testing.T) {
	body := `{"currency":"INR","items":[{"sku":"` + strings.Repeat("x", maxRequestBytes) + `","quantity":1}]}`
	recorder := postOrder(NewHandler(newMemoryStore()), "oversized", body)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", recorder.Code)
	}
}

func TestCreateOrderConcurrentSameKey(t *testing.T) {
	handler := NewHandler(newMemoryStore())
	const callers = 20
	responses := make(chan domain.AcceptedOrder, callers)
	errorsCh := make(chan error, callers)
	var wait sync.WaitGroup
	for i := 0; i < callers; i++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			recorder := postOrder(handler, "same-key", `{"currency":"INR","items":[{"sku":"A","quantity":1}]}`)
			if recorder.Code != http.StatusAccepted {
				errorsCh <- fmt.Errorf("status %d: %s", recorder.Code, recorder.Body.String())
				return
			}
			var accepted domain.AcceptedOrder
			if err := json.Unmarshal(recorder.Body.Bytes(), &accepted); err != nil {
				errorsCh <- err
				return
			}
			responses <- accepted
		}()
	}
	wait.Wait()
	close(responses)
	close(errorsCh)
	for err := range errorsCh {
		t.Fatal(err)
	}
	var first domain.AcceptedOrder
	for response := range responses {
		if first.OrderID == "" {
			first = response
			continue
		}
		if response != first {
			t.Fatalf("concurrent response %#v differs from first %#v", response, first)
		}
	}
	if first.OrderID == "" {
		t.Fatal("no accepted response")
	}
}

func postOrder(handler http.Handler, key, body string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/orders", strings.NewReader(body))
	request.Header.Set("Idempotency-Key", key)
	handler.ServeHTTP(recorder, request)
	return recorder
}
