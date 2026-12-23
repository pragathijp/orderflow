package mockapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	testOrderID = "4a9ceaad-6e65-4c84-b716-0c2b9f46f390"
	testAttempt = "57afcf98-7c9e-4b09-b1d0-0f5b587344ae"
)

func testRequest() QuoteRequest {
	return QuoteRequest{OrderID: testOrderID, PricingAttemptID: testAttempt, Currency: "INR", Items: []QuoteItem{
		{LineNumber: 1, SKU: "SKU-A", Quantity: 2}, {LineNumber: 2, SKU: "SKU-B", Quantity: 1},
	}}
}

func testCalculator(t *testing.T, prices map[string]int64) *Calculator {
	t.Helper()
	catalog, err := NewCatalog("test-v1", prices)
	if err != nil {
		t.Fatal(err)
	}
	calculator, err := NewCalculator(catalog)
	if err != nil {
		t.Fatal(err)
	}
	return calculator
}

func TestCalculateSingleSKUAndMultipleQuantities(t *testing.T) {
	calculator := testCalculator(t, map[string]int64{"SKU-A": 1250})
	request := testRequest()
	request.Items = []QuoteItem{{LineNumber: 1, SKU: "SKU-A", Quantity: 3}}
	response, err := calculator.Calculate(request)
	if err != nil {
		t.Fatal(err)
	}
	if response.TotalPaise != 3750 || response.Items[0].UnitPricePaise != 1250 || response.Items[0].LineTotalPaise != 3750 {
		t.Fatalf("unexpected quote: %#v", response)
	}
}

func TestCalculateMultipleSKUsAndDeterminism(t *testing.T) {
	calculator := testCalculator(t, map[string]int64{"SKU-A": 1250, "SKU-B": 49900})
	request := testRequest()
	first, err := calculator.Calculate(request)
	if err != nil {
		t.Fatal(err)
	}
	second, err := calculator.Calculate(request)
	if err != nil {
		t.Fatal(err)
	}
	if first.TotalPaise != 52400 || first.QuoteID != second.QuoteID || first.CatalogVersion != "test-v1" {
		t.Fatalf("quote not deterministic or incorrect: first=%#v second=%#v", first, second)
	}
}

func TestCalculateRejectsInvalidRequests(t *testing.T) {
	calculator := testCalculator(t, map[string]int64{"SKU-A": 100})
	base := testRequest()
	base.Items = []QuoteItem{{LineNumber: 1, SKU: "SKU-A", Quantity: 1}}
	cases := []struct {
		name   string
		change func(*QuoteRequest)
		code   string
	}{
		{"invalid order id", func(r *QuoteRequest) { r.OrderID = "bad" }, "invalid_order_id"},
		{"invalid attempt id", func(r *QuoteRequest) { r.PricingAttemptID = "bad" }, "invalid_pricing_attempt_id"},
		{"unsupported currency", func(r *QuoteRequest) { r.Currency = "USD" }, "unsupported_currency"},
		{"empty items", func(r *QuoteRequest) { r.Items = nil }, "invalid_items"},
		{"zero line", func(r *QuoteRequest) { r.Items[0].LineNumber = 0 }, "invalid_line_number"},
		{"duplicate line", func(r *QuoteRequest) { r.Items = append(r.Items, QuoteItem{LineNumber: 1, SKU: "SKU-A", Quantity: 1}) }, "duplicate_line_number"},
		{"empty sku", func(r *QuoteRequest) { r.Items[0].SKU = " " }, "invalid_sku"},
		{"long sku", func(r *QuoteRequest) { r.Items[0].SKU = strings.Repeat("x", 101) }, "invalid_sku"},
		{"zero quantity", func(r *QuoteRequest) { r.Items[0].Quantity = 0 }, "invalid_quantity"},
		{"negative quantity", func(r *QuoteRequest) { r.Items[0].Quantity = -1 }, "invalid_quantity"},
		{"unknown sku", func(r *QuoteRequest) { r.Items[0].SKU = "MISSING" }, "unknown_sku"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			request := base
			request.Items = append([]QuoteItem(nil), base.Items...)
			tc.change(&request)
			_, err := calculator.Calculate(request)
			var failure *apiFailure
			if err == nil || !asFailure(err, &failure) || failure.code != tc.code {
				t.Fatalf("expected %q failure, got %v", tc.code, err)
			}
		})
	}
}

func TestCalculateDetectsMultiplicationAndSumOverflow(t *testing.T) {
	t.Run("multiplication", func(t *testing.T) {
		calculator := testCalculator(t, map[string]int64{"SKU-A": math.MaxInt64})
		request := testRequest()
		request.Items = []QuoteItem{{LineNumber: 1, SKU: "SKU-A", Quantity: 2}}
		_, err := calculator.Calculate(request)
		assertFailureCode(t, err, "arithmetic_overflow")
	})
	t.Run("sum", func(t *testing.T) {
		calculator := testCalculator(t, map[string]int64{"SKU-A": math.MaxInt64, "SKU-B": 1})
		request := testRequest()
		request.Items = []QuoteItem{{LineNumber: 1, SKU: "SKU-A", Quantity: 1}, {LineNumber: 2, SKU: "SKU-B", Quantity: 1}}
		_, err := calculator.Calculate(request)
		assertFailureCode(t, err, "arithmetic_overflow")
	})
}

func TestIdempotencyKeyBindsAttemptAndContent(t *testing.T) {
	request := testRequest()
	key, err := IdempotencyKey(request)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(key, "pricing-attempt:"+testAttempt+":") || len(key) > maxIDemKeyBytes {
		t.Fatalf("unexpected idempotency key format/length: %q", key)
	}
	changed := request
	changed.Items = append([]QuoteItem(nil), request.Items...)
	changed.Items[0].Quantity++
	changedKey, err := IdempotencyKey(changed)
	if err != nil {
		t.Fatal(err)
	}
	if changedKey == key {
		t.Fatal("changed request content produced same idempotency key")
	}
}

func TestHandlerSuccessRepeatAndIdempotencyConflict(t *testing.T) {
	handler, err := NewHandler(testCalculator(t, map[string]int64{"SKU-A": 1250, "SKU-B": 49900}), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	request := testRequest()
	body, _ := json.Marshal(request)
	key, err := IdempotencyKey(request)
	if err != nil {
		t.Fatal(err)
	}
	first := performQuote(handler, body, key)
	second := performQuote(handler, body, key)
	if first.Code != http.StatusOK || second.Code != http.StatusOK || first.Body.String() != second.Body.String() {
		t.Fatalf("repeat did not produce identical success: first=%d %s second=%d %s", first.Code, first.Body, second.Code, second.Body)
	}
	var got QuoteResponse
	if err := json.Unmarshal(first.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	var repeated QuoteResponse
	if err := json.Unmarshal(second.Body.Bytes(), &repeated); err != nil {
		t.Fatal(err)
	}
	if got.TotalPaise != 52400 || got.Currency != "INR" {
		t.Fatalf("unexpected response: %#v", got)
	}
	if got.QuoteID == "" || got.QuoteID != repeated.QuoteID {
		t.Fatalf("repeated attempt quote ID changed: first=%q repeated=%q", got.QuoteID, repeated.QuoteID)
	}
	reordered := request
	reordered.Items = []QuoteItem{request.Items[1], request.Items[0]}
	reorderedKey, err := IdempotencyKey(reordered)
	if err != nil {
		t.Fatal(err)
	}
	if reorderedKey != key {
		t.Fatal("line ordering changed the canonical request key")
	}
	reorderedResponse := performQuote(handler, mustJSONBytes(t, reordered), key)
	if reorderedResponse.Code != http.StatusOK || reorderedResponse.Body.String() != first.Body.String() {
		t.Fatalf("line reordering did not produce canonical response: %d %s", reorderedResponse.Code, reorderedResponse.Body)
	}

	changed := request
	changed.Items = append([]QuoteItem(nil), request.Items...)
	changed.Items[0].Quantity++
	changedBody, _ := json.Marshal(changed)
	conflict := performQuote(handler, changedBody, key)
	assertHTTPError(t, conflict, http.StatusConflict, "idempotency_conflict")

	otherAttempt := request
	otherAttempt.PricingAttemptID = "83a6474b-1e07-401b-b5d3-7e535ac09726"
	otherBody, _ := json.Marshal(otherAttempt)
	identityConflict := performQuote(handler, otherBody, key)
	assertHTTPError(t, identityConflict, http.StatusConflict, "idempotency_conflict")
}

func TestDifferentPricingAttemptsProduceDifferentQuoteIDs(t *testing.T) {
	handler, err := NewHandler(testCalculator(t, map[string]int64{"SKU-A": 1250, "SKU-B": 49900}), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	firstRequest := testRequest()
	secondRequest := firstRequest
	secondRequest.PricingAttemptID = "83a6474b-1e07-401b-b5d3-7e535ac09726"
	firstKey, err := IdempotencyKey(firstRequest)
	if err != nil {
		t.Fatal(err)
	}
	secondKey, err := IdempotencyKey(secondRequest)
	if err != nil {
		t.Fatal(err)
	}
	firstResponse := performQuote(handler, mustJSONBytes(t, firstRequest), firstKey)
	secondResponse := performQuote(handler, mustJSONBytes(t, secondRequest), secondKey)
	if firstResponse.Code != http.StatusOK || secondResponse.Code != http.StatusOK {
		t.Fatalf("quote requests failed: first=%d %s second=%d %s", firstResponse.Code, firstResponse.Body, secondResponse.Code, secondResponse.Body)
	}
	var firstQuote, secondQuote QuoteResponse
	if err := json.Unmarshal(firstResponse.Body.Bytes(), &firstQuote); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(secondResponse.Body.Bytes(), &secondQuote); err != nil {
		t.Fatal(err)
	}
	if firstQuote.QuoteID == "" || secondQuote.QuoteID == "" || firstQuote.QuoteID == secondQuote.QuoteID {
		t.Fatalf("different attempts did not receive distinct quote IDs: first=%q second=%q", firstQuote.QuoteID, secondQuote.QuoteID)
	}
}

func TestHandlerValidationAndErrorMapping(t *testing.T) {
	handler, err := NewHandler(testCalculator(t, map[string]int64{"SKU-A": 100}), 300)
	if err != nil {
		t.Fatal(err)
	}
	valid := testRequest()
	valid.Items = []QuoteItem{{LineNumber: 1, SKU: "SKU-A", Quantity: 1}}
	key, _ := IdempotencyKey(valid)
	cases := []struct {
		name, method, path, contentType, body, key string
		status                                     int
		code                                       string
	}{
		{"malformed JSON", "POST", quotePath, "application/json", `{`, key, http.StatusBadRequest, "malformed_json"},
		{"missing fields", "POST", quotePath, "application/json", `{}`, key, http.StatusUnprocessableEntity, "invalid_order_id"},
		{"unsupported currency", "POST", quotePath, "application/json", `{"order_id":"` + testOrderID + `","pricing_attempt_id":"` + testAttempt + `","currency":"USD","items":[{"line_number":1,"sku":"SKU-A","quantity":1}]}`, "", http.StatusUnprocessableEntity, "unsupported_currency"},
		{"missing key", "POST", quotePath, "application/json", mustJSON(t, valid), "", http.StatusBadRequest, "invalid_idempotency_key"},
		{"invalid key format", "POST", quotePath, "application/json", mustJSON(t, valid), "pricing-attempt:" + testAttempt, http.StatusBadRequest, "invalid_idempotency_key"},
		{"oversized", "POST", quotePath, "application/json", mustJSON(t, valid) + strings.Repeat(" ", 350), key, http.StatusRequestEntityTooLarge, "request_too_large"},
		{"wrong content type", "POST", quotePath, "text/plain", mustJSON(t, valid), key, http.StatusUnsupportedMediaType, "unsupported_media_type"},
		{"wrong method", "GET", quotePath, "", "", "", http.StatusMethodNotAllowed, "method_not_allowed"},
		{"wrong path", "POST", "/missing", "", "", "", http.StatusNotFound, "not_found"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			if tc.key != "" {
				req.Header.Set("Idempotency-Key", tc.key)
			}
			handler.ServeHTTP(recorder, req)
			assertHTTPError(t, recorder, tc.status, tc.code)
		})
	}
}

func TestHandlerUnknownSKUAndArithmeticOverflowResponses(t *testing.T) {
	for _, tc := range []struct {
		name   string
		prices map[string]int64
		item   QuoteItem
	}{
		{"unknown SKU", map[string]int64{"SKU-A": 100}, QuoteItem{LineNumber: 1, SKU: "MISSING", Quantity: 1}},
		{"overflow", map[string]int64{"SKU-A": math.MaxInt64}, QuoteItem{LineNumber: 1, SKU: "SKU-A", Quantity: 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler, err := NewHandler(testCalculator(t, tc.prices), 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			request := testRequest()
			request.Items = []QuoteItem{tc.item}
			body := mustJSON(t, request)
			key, err := IdempotencyKey(request)
			if err != nil {
				t.Fatal(err)
			}
			response := performQuote(handler, []byte(body), key)
			want := "unknown_sku"
			if tc.name == "overflow" {
				want = "arithmetic_overflow"
			}
			assertHTTPError(t, response, http.StatusUnprocessableEntity, want)
		})
	}
}

func TestLoadCatalogValidation(t *testing.T) {
	directory := t.TempDir()
	valid := `{"version":"test-v1","prices":[{"sku":"SKU-A","unit_price_paise":1}]}`
	cases := []struct {
		name, content string
		wantErr       bool
	}{
		{"valid", valid, false},
		{"invalid JSON", `{`, true},
		{"duplicate SKU", `{"version":"v1","prices":[{"sku":"A","unit_price_paise":1},{"sku":"A","unit_price_paise":2}]}`, true},
		{"invalid price", `{"version":"v1","prices":[{"sku":"A","unit_price_paise":0}]}`, true},
		{"negative price", `{"version":"v1","prices":[{"sku":"A","unit_price_paise":-1}]}`, true},
		{"invalid version", `{"version":" ","prices":[{"sku":"A","unit_price_paise":1}]}`, true},
		{"unknown field", `{"version":"v1","prices":[{"sku":"A","unit_price_paise":1}],"extra":true}`, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(directory, "catalog.json")
			if err := os.WriteFile(path, []byte(tc.content), 0600); err != nil {
				t.Fatal(err)
			}
			catalog, err := LoadCatalog(path)
			if (err != nil) != tc.wantErr {
				t.Fatalf("LoadCatalog error=%v wantErr=%v", err, tc.wantErr)
			}
			if err == nil && (catalog.Version() != "test-v1" || catalog.prices["SKU-A"] != 1) {
				t.Fatalf("unexpected catalog: %#v", catalog)
			}
		})
	}
	if _, err := LoadCatalog(filepath.Join(directory, "missing.json")); err == nil {
		t.Fatal("expected missing catalog to fail")
	}
}

func performQuote(handler http.Handler, body []byte, key string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, quotePath, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	handler.ServeHTTP(recorder, req)
	return recorder
}

func assertHTTPError(t *testing.T, response *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	if response.Code != status {
		t.Fatalf("status=%d want=%d body=%s", response.Code, status, response.Body)
	}
	var envelope errorEnvelope
	if err := json.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if envelope.Error.Code != code {
		t.Fatalf("error code=%q want=%q", envelope.Error.Code, code)
	}
	if envelope.Error.Message == "" {
		t.Fatal("error message is empty")
	}
}

func assertFailureCode(t *testing.T, err error, code string) {
	t.Helper()
	var failure *apiFailure
	if !asFailure(err, &failure) || failure.code != code {
		t.Fatalf("error=%v want code=%q", err, code)
	}
}

func asFailure(err error, target **apiFailure) bool { return errors.As(err, target) }

func mustJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}

func mustJSONBytes(t *testing.T, value any) []byte {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}
