package pricingclient

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pragathijp/orderflow/internal/pricingcontract"
)

const (
	testOrderID   = "4a9ceaad-6e65-4c84-b716-0c2b9f46f390"
	testAttemptID = "57afcf98-7c9e-4b09-b1d0-0f5b587344ae"
)

func testRequest() pricingcontract.QuoteRequest {
	return pricingcontract.QuoteRequest{OrderID: testOrderID, PricingAttemptID: testAttemptID, Currency: "INR", Items: []pricingcontract.QuoteItem{
		{LineNumber: 1, SKU: "SKU-A", Quantity: 2},
		{LineNumber: 2, SKU: "SKU-B", Quantity: 1},
	}}
}

func testResponse(request pricingcontract.QuoteRequest) pricingcontract.QuoteResponse {
	return pricingcontract.QuoteResponse{
		QuoteID: expectedQuoteID(request.PricingAttemptID), OrderID: request.OrderID, PricingAttemptID: request.PricingAttemptID,
		Currency: "INR", CatalogVersion: "local-sample-v1", Items: []pricingcontract.QuoteResponseItem{
			{LineNumber: 1, SKU: "SKU-A", Quantity: 2, UnitPricePaise: 1250, LineTotalPaise: 2500},
			{LineNumber: 2, SKU: "SKU-B", Quantity: 1, UnitPricePaise: 49900, LineTotalPaise: 49900},
		}, TotalPaise: 52400,
	}
}

func testClient(t *testing.T, serverURL string, timeout time.Duration, maxResponseBytes int64) *Client {
	t.Helper()
	client, err := New(serverURL, timeout, maxResponseBytes)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func testKey(t *testing.T, request pricingcontract.QuoteRequest) string {
	t.Helper()
	key, err := pricingcontract.IdempotencyKey(request)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestQuoteSendsContractAndValidatesSuccess(t *testing.T) {
	request := testRequest()
	key := testKey(t, request)
	wantBody, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != quoteEndpoint {
			t.Errorf("request target=%s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Idempotency-Key"); got != key {
			t.Errorf("Idempotency-Key=%q, want stable key", got)
		}
		if r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Accept") != "application/json" {
			t.Errorf("unexpected content negotiation headers: %#v", r.Header)
		}
		body, readErr := io.ReadAll(r.Body)
		if readErr != nil || string(body) != string(wantBody) {
			t.Errorf("request body=%s, err=%v; want %s", body, readErr, wantBody)
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(testResponse(request))
	}))
	defer server.Close()

	got, err := testClient(t, server.URL, time.Second, 1<<20).Quote(context.Background(), request, key)
	if err != nil {
		t.Fatal(err)
	}
	if got.TotalPaise != 52400 || got.CatalogVersion != "local-sample-v1" || len(got.Items) != 2 {
		t.Fatalf("unexpected quote: %#v", got)
	}
}

func TestQuoteClassifiesAPIErrors(t *testing.T) {
	for _, test := range []struct {
		name      string
		status    int
		retryable bool
		wantKind  ErrorKind
	}{
		{"retryable server failure", http.StatusInternalServerError, true, ErrorRetryableAPI},
		{"permanent unknown SKU", http.StatusUnprocessableEntity, false, ErrorPermanentAPI},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := testRequest()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(test.status)
				_ = json.NewEncoder(w).Encode(pricingcontract.ErrorEnvelope{Error: pricingcontract.APIError{Code: "test_failure", Message: "safe message", Retryable: test.retryable}})
			}))
			defer server.Close()
			_, err := testClient(t, server.URL, time.Second, 1<<20).Quote(context.Background(), request, testKey(t, request))
			var clientErr *ClientError
			if !errors.As(err, &clientErr) || clientErr.Kind != test.wantKind || clientErr.Retryable != test.retryable || clientErr.Code != "test_failure" || clientErr.HTTPStatus != test.status {
				t.Fatalf("error=%#v, want kind %s", err, test.wantKind)
			}
		})
	}
}

func TestQuoteClassifiesTimeoutCancellationAndConnectionFailure(t *testing.T) {
	request := testRequest()
	key := testKey(t, request)
	t.Run("timeout", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			time.Sleep(100 * time.Millisecond)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(testResponse(request))
		}))
		defer server.Close()
		_, err := testClient(t, server.URL, 10*time.Millisecond, 1<<20).Quote(context.Background(), request, key)
		assertClientErrorKind(t, err, ErrorTimeout, true)
	})
	t.Run("caller cancellation", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			close(started)
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		defer server.Close()
		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)
		go func() {
			_, err := testClient(t, server.URL, time.Second, 1<<20).Quote(ctx, request, key)
			result <- err
		}()
		<-started
		cancel()
		err := <-result
		close(release)
		assertClientErrorKind(t, err, ErrorCancelled, false)
	})
	t.Run("connection failure", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		address := listener.Addr().String()
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
		_, err = testClient(t, "http://"+address, time.Second, 1<<20).Quote(context.Background(), request, key)
		assertClientErrorKind(t, err, ErrorTransport, true)
	})
}

func TestQuoteRejectsMalformedAndOversizedResponses(t *testing.T) {
	request := testRequest()
	key := testKey(t, request)
	tests := []struct {
		name        string
		status      int
		contentType string
		body        string
		limit       int64
	}{
		{"malformed JSON", http.StatusOK, "application/json", `{`, 1 << 20},
		{"trailing JSON", http.StatusOK, "application/json", `{} {}`, 1 << 20},
		{"wrong media type", http.StatusOK, "text/plain", `{}`, 1 << 20},
		{"oversized response", http.StatusOK, "application/json", strings.Repeat("x", 2048), 1 << 10},
		{"malformed API error", http.StatusInternalServerError, "application/json", `{`, 1 << 20},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", test.contentType)
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, test.body)
			}))
			defer server.Close()
			_, err := testClient(t, server.URL, time.Second, test.limit).Quote(context.Background(), request, key)
			assertClientErrorKind(t, err, ErrorMalformedResponse, false)
		})
	}
}

func TestQuoteRejectsMismatchedIdentityLinesAndTotals(t *testing.T) {
	request := testRequest()
	key := testKey(t, request)
	mutations := []struct {
		name   string
		change func(*pricingcontract.QuoteResponse)
	}{
		{"order id", func(r *pricingcontract.QuoteResponse) { r.OrderID = "3d598f9f-4f7c-42bd-8e69-25302e21f430" }},
		{"attempt id", func(r *pricingcontract.QuoteResponse) { r.PricingAttemptID = "3d598f9f-4f7c-42bd-8e69-25302e21f430" }},
		{"currency", func(r *pricingcontract.QuoteResponse) { r.Currency = "USD" }},
		{"catalog version", func(r *pricingcontract.QuoteResponse) { r.CatalogVersion = " " }},
		{"quote id", func(r *pricingcontract.QuoteResponse) { r.QuoteID = "quote-wrong" }},
		{"missing line", func(r *pricingcontract.QuoteResponse) { r.Items = r.Items[:1] }},
		{"wrong line number", func(r *pricingcontract.QuoteResponse) { r.Items[0].LineNumber = 3 }},
		{"wrong SKU", func(r *pricingcontract.QuoteResponse) { r.Items[0].SKU = "SKU-OTHER" }},
		{"wrong quantity", func(r *pricingcontract.QuoteResponse) { r.Items[0].Quantity++ }},
		{"zero unit price", func(r *pricingcontract.QuoteResponse) { r.Items[0].UnitPricePaise = 0 }},
		{"wrong line total", func(r *pricingcontract.QuoteResponse) { r.Items[0].LineTotalPaise++ }},
		{"wrong total", func(r *pricingcontract.QuoteResponse) { r.TotalPaise++ }},
		{"duplicate line", func(r *pricingcontract.QuoteResponse) { r.Items[1].LineNumber = r.Items[0].LineNumber }},
		{"overflow", func(r *pricingcontract.QuoteResponse) {
			r.Items[0].UnitPricePaise = int64(^uint64(0) >> 1)
			r.Items[0].LineTotalPaise = 1
		}},
	}
	for _, test := range mutations {
		t.Run(test.name, func(t *testing.T) {
			response := testResponse(request)
			test.change(&response)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(response)
			}))
			defer server.Close()
			_, err := testClient(t, server.URL, time.Second, 1<<20).Quote(context.Background(), request, key)
			assertClientErrorKind(t, err, ErrorMalformedResponse, false)
		})
	}
}

func TestQuoteDoesNotExposeKeyOrCredentials(t *testing.T) {
	secretURL := "http://worker-secret:password@127.0.0.1:8081"
	if _, err := New(secretURL, time.Second, 1<<20); err == nil || strings.Contains(err.Error(), "password") || strings.Contains(err.Error(), "worker-secret") {
		t.Fatalf("credential-bearing URL was accepted or leaked: %v", err)
	}
	request := testRequest()
	_, err := testClient(t, "http://127.0.0.1:1", time.Second, 1<<20).Quote(context.Background(), request, "secret-idempotency-key")
	if err == nil || strings.Contains(err.Error(), "secret-idempotency-key") {
		t.Fatalf("invalid key error unexpectedly exposes key: %v", err)
	}
}

func assertClientErrorKind(t *testing.T, err error, kind ErrorKind, retryable bool) {
	t.Helper()
	var clientErr *ClientError
	if !errors.As(err, &clientErr) || clientErr.Kind != kind || clientErr.Retryable != retryable {
		t.Fatalf("error=%#v, want kind=%s retryable=%v", err, kind, retryable)
	}
}

func TestExpectedQuoteIDMatchesMockAPIFormat(t *testing.T) {
	digest := sha256.Sum256([]byte("orderflow-quote-v1:" + strings.ToLower(testAttemptID)))
	want := "quote-" + hex.EncodeToString(digest[:])
	if got := expectedQuoteID(testAttemptID); got != want {
		t.Fatalf("expectedQuoteID()=%q, want %q", got, want)
	}
}
