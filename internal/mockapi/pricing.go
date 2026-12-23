// Package mockapi provides the deterministic local pricing API.
package mockapi

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/pragathijp/orderflow/internal/pricingcontract"
	"io"
	"math"
	"mime"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strings"
)

const (
	DefaultMaxItems = 100
	maxCatalogItems = 10000
	maxCatalogBytes = 4 << 20
	maxSKUBytes     = 100
	maxIDemKeyBytes = 128
	quotePath       = "/v1/quotes"
)

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89aAbB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$`)
var idempotencyKeyPattern = regexp.MustCompile(`^pricing-attempt:[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}:[0-9a-f]{64}$`)

type Catalog struct {
	version string
	prices  map[string]int64
}

func (c *Catalog) Version() string { return c.version }

type catalogFile struct {
	Version     string        `json:"version"`
	Description string        `json:"description,omitempty"`
	Prices      []catalogItem `json:"prices"`
}

type catalogItem struct {
	SKU            string `json:"sku"`
	UnitPricePaise int64  `json:"unit_price_paise"`
}

func readCatalogFile(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxCatalogBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxCatalogBytes {
		return nil, fmt.Errorf("catalog exceeds %d bytes", maxCatalogBytes)
	}
	return data, nil
}

// LoadCatalog reads and validates a catalog once. The returned catalog is immutable.
func LoadCatalog(path string) (*Catalog, error) {
	data, err := readCatalogFile(path)
	if err != nil {
		return nil, fmt.Errorf("read pricing catalog: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var file catalogFile
	if err := decoder.Decode(&file); err != nil {
		return nil, fmt.Errorf("decode pricing catalog: %w", err)
	}
	if err := ensureSingleJSONValue(decoder); err != nil {
		return nil, fmt.Errorf("decode pricing catalog: %w", err)
	}
	if strings.TrimSpace(file.Version) == "" || strings.TrimSpace(file.Version) != file.Version || len(file.Version) > 100 {
		return nil, errors.New("catalog version must contain between 1 and 100 characters")
	}
	if len(file.Prices) == 0 {
		return nil, errors.New("catalog must contain at least one price")
	}
	if len(file.Prices) > maxCatalogItems {
		return nil, fmt.Errorf("catalog may contain at most %d prices", maxCatalogItems)
	}
	prices := make(map[string]int64, len(file.Prices))
	for _, item := range file.Prices {
		if item.SKU == "" || strings.TrimSpace(item.SKU) != item.SKU || len(item.SKU) > maxSKUBytes {
			return nil, errors.New("catalog SKU must be nonempty, trimmed, and at most 100 bytes")
		}
		if item.UnitPricePaise <= 0 {
			return nil, fmt.Errorf("catalog price for SKU %q must be a positive integer number of paise", item.SKU)
		}
		if _, exists := prices[item.SKU]; exists {
			return nil, fmt.Errorf("catalog contains duplicate SKU %q", item.SKU)
		}
		prices[item.SKU] = item.UnitPricePaise
	}
	return &Catalog{version: file.Version, prices: prices}, nil
}

// NewCatalog constructs an immutable catalog; intended for tests and in-process callers.
func NewCatalog(version string, prices map[string]int64) (*Catalog, error) {
	if strings.TrimSpace(version) == "" || strings.TrimSpace(version) != version || len(version) > 100 || len(prices) == 0 || len(prices) > maxCatalogItems {
		return nil, errors.New("catalog requires a bounded version and at least one SKU price")
	}
	copyOfPrices := make(map[string]int64, len(prices))
	for sku, price := range prices {
		if sku == "" || strings.TrimSpace(sku) != sku || len(sku) > maxSKUBytes || price <= 0 {
			return nil, fmt.Errorf("invalid catalog entry for SKU %q", sku)
		}
		copyOfPrices[sku] = price
	}
	return &Catalog{version: version, prices: copyOfPrices}, nil
}

type QuoteRequest = pricingcontract.QuoteRequest
type QuoteItem = pricingcontract.QuoteItem
type QuoteResponse = pricingcontract.QuoteResponse
type QuoteResponseItem = pricingcontract.QuoteResponseItem
type APIError = pricingcontract.APIError

type errorEnvelope = pricingcontract.ErrorEnvelope

type apiFailure struct {
	status    int
	code      string
	message   string
	retryable bool
}

func (e *apiFailure) Error() string { return e.message }

type Calculator struct{ catalog *Catalog }

func NewCalculator(catalog *Catalog) (*Calculator, error) {
	if catalog == nil || len(catalog.prices) == 0 {
		return nil, errors.New("a validated pricing catalog is required")
	}
	return &Calculator{catalog: catalog}, nil
}

func (c *Calculator) Calculate(request QuoteRequest) (QuoteResponse, error) {
	if err := validateRequest(request); err != nil {
		return QuoteResponse{}, err
	}
	response := QuoteResponse{
		QuoteID: quoteID(request.PricingAttemptID), OrderID: request.OrderID,
		PricingAttemptID: request.PricingAttemptID, Currency: "INR",
		CatalogVersion: c.catalog.version, Items: make([]QuoteResponseItem, 0, len(request.Items)),
	}
	var total int64
	items := append([]QuoteItem(nil), request.Items...)
	sort.Slice(items, func(i, j int) bool { return items[i].LineNumber < items[j].LineNumber })
	for _, item := range items {
		unitPrice, exists := c.catalog.prices[item.SKU]
		if !exists {
			return QuoteResponse{}, &apiFailure{http.StatusUnprocessableEntity, "unknown_sku", "A requested SKU is not present in the pricing catalog", false}
		}
		if unitPrice > math.MaxInt64/item.Quantity {
			return QuoteResponse{}, &apiFailure{http.StatusUnprocessableEntity, "arithmetic_overflow", "The requested price exceeds the supported monetary range", false}
		}
		lineTotal := unitPrice * item.Quantity
		if total > math.MaxInt64-lineTotal {
			return QuoteResponse{}, &apiFailure{http.StatusUnprocessableEntity, "arithmetic_overflow", "The requested total exceeds the supported monetary range", false}
		}
		total += lineTotal
		response.Items = append(response.Items, QuoteResponseItem{LineNumber: item.LineNumber, SKU: item.SKU, Quantity: item.Quantity, UnitPricePaise: unitPrice, LineTotalPaise: lineTotal})
	}
	response.TotalPaise = total
	return response, nil
}

func validateRequest(request QuoteRequest) error {
	if !uuidPattern.MatchString(request.OrderID) {
		return &apiFailure{http.StatusUnprocessableEntity, "invalid_order_id", "order_id must be a valid UUID", false}
	}
	if !uuidPattern.MatchString(request.PricingAttemptID) {
		return &apiFailure{http.StatusUnprocessableEntity, "invalid_pricing_attempt_id", "pricing_attempt_id must be a valid UUID", false}
	}
	if request.Currency != "INR" {
		return &apiFailure{http.StatusUnprocessableEntity, "unsupported_currency", "Only INR is supported", false}
	}
	if len(request.Items) == 0 || len(request.Items) > DefaultMaxItems {
		return &apiFailure{http.StatusUnprocessableEntity, "invalid_items", "items must contain between 1 and 100 entries", false}
	}
	seen := make(map[int64]struct{}, len(request.Items))
	for _, item := range request.Items {
		if item.LineNumber <= 0 {
			return &apiFailure{http.StatusUnprocessableEntity, "invalid_line_number", "line_number must be positive", false}
		}
		if _, exists := seen[item.LineNumber]; exists {
			return &apiFailure{http.StatusUnprocessableEntity, "duplicate_line_number", "line_number values must be unique", false}
		}
		seen[item.LineNumber] = struct{}{}
		if item.SKU == "" || strings.TrimSpace(item.SKU) != item.SKU || len(item.SKU) > maxSKUBytes {
			return &apiFailure{http.StatusUnprocessableEntity, "invalid_sku", "SKU must be nonempty, trimmed, and at most 100 bytes", false}
		}
		if item.Quantity <= 0 {
			return &apiFailure{http.StatusUnprocessableEntity, "invalid_quantity", "quantity must be positive", false}
		}
	}
	return nil
}

// IdempotencyKey returns the exact key format accepted by the API. The digest
// binds the logical attempt to the canonical validated request content.
func IdempotencyKey(request QuoteRequest) (string, error) {
	if err := validateRequest(request); err != nil {
		return "", err
	}
	key, err := pricingcontract.IdempotencyKey(request)
	if err != nil {
		return "", fmt.Errorf("encode canonical pricing request: %w", err)
	}
	return key, nil
}

func quoteID(attemptID string) string {
	sum := sha256.Sum256([]byte("orderflow-quote-v1:" + strings.ToLower(attemptID)))
	return "quote-" + hex.EncodeToString(sum[:])
}

type Handler struct {
	calculator   *Calculator
	maxBodyBytes int64
}

func NewHandler(calculator *Calculator, maxBodyBytes int64) (*Handler, error) {
	if calculator == nil || maxBodyBytes <= 0 {
		return nil, errors.New("calculator and positive request size limit are required")
	}
	return &Handler{calculator: calculator, maxBodyBytes: maxBodyBytes}, nil
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != quotePath {
		writeAPIError(w, http.StatusNotFound, "not_found", "The requested endpoint was not found", false)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "Use POST for this endpoint", false)
		return
	}
	mediaType, _, mediaTypeErr := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if mediaTypeErr != nil || mediaType != "application/json" {
		writeAPIError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json", false)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, h.maxBodyBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var request QuoteRequest
	if err := decoder.Decode(&request); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "request_too_large", "Request body exceeds the configured size limit", false)
			return
		}
		writeAPIError(w, http.StatusBadRequest, "malformed_json", "Request body must contain valid quote JSON", false)
		return
	}
	if err := ensureSingleJSONValue(decoder); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "request_too_large", "Request body exceeds the configured size limit", false)
			return
		}
		writeAPIError(w, http.StatusBadRequest, "malformed_json", "Request body must contain exactly one JSON value", false)
		return
	}
	if err := validateRequest(request); err != nil {
		writeFailure(w, err)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if len(key) == 0 || len(key) > maxIDemKeyBytes {
		writeAPIError(w, http.StatusBadRequest, "invalid_idempotency_key", "Idempotency-Key is required and must be at most 128 bytes", false)
		return
	}
	if !idempotencyKeyPattern.MatchString(key) {
		writeAPIError(w, http.StatusBadRequest, "invalid_idempotency_key", "Idempotency-Key does not match the required format", false)
		return
	}
	expected, err := IdempotencyKey(request)
	if err != nil {
		writeFailure(w, err)
		return
	}
	if key != expected {
		writeAPIError(w, http.StatusConflict, "idempotency_conflict", "Idempotency-Key does not match this pricing attempt and request", false)
		return
	}
	response, err := h.calculator.Calculate(request)
	if err != nil {
		writeFailure(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, response)
}

func ensureSingleJSONValue(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("extra JSON value")
		}
		return err
	}
	return nil
}

func writeFailure(w http.ResponseWriter, err error) {
	var failure *apiFailure
	if errors.As(err, &failure) {
		writeAPIError(w, failure.status, failure.code, failure.message, failure.retryable)
		return
	}
	writeAPIError(w, http.StatusInternalServerError, "internal_error", "The quote could not be calculated", true)
}

func writeAPIError(w http.ResponseWriter, status int, code, message string, retryable bool) {
	writeJSON(w, status, errorEnvelope{Error: APIError{Code: code, Message: message, Retryable: retryable}})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
