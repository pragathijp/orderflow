// Package pricingclient calls the standalone deterministic pricing API.
package pricingclient

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/pragathijp/orderflow/internal/pricingcontract"
)

const (
	quoteEndpoint       = "/v1/quotes"
	minimumResponseSize = 1 << 10
	maximumResponseSize = 8 << 20
	minimumHTTPTimeout  = 10 * time.Millisecond
	maximumHTTPTimeout  = 2 * time.Minute
)

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89aAbB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$`)

type ErrorKind string

const (
	ErrorInvalidRequest    ErrorKind = "invalid_request"
	ErrorTransport         ErrorKind = "transport"
	ErrorTimeout           ErrorKind = "timeout"
	ErrorCancelled         ErrorKind = "cancelled"
	ErrorRetryableAPI      ErrorKind = "retryable_api"
	ErrorPermanentAPI      ErrorKind = "permanent_api"
	ErrorMalformedResponse ErrorKind = "malformed_response"
)

// ClientError contains only safe, structured details. It intentionally omits
// the request URL, request headers, response body, and underlying transport text.
type ClientError struct {
	Kind       ErrorKind
	Code       string
	HTTPStatus int
	Retryable  bool
}

func (e *ClientError) Error() string {
	if e.HTTPStatus != 0 {
		return fmt.Sprintf("pricing API %s failure (HTTP %d)", e.Kind, e.HTTPStatus)
	}
	return "pricing API " + string(e.Kind) + " failure"
}

type Client struct {
	endpoint         string
	http             *http.Client
	maxResponseBytes int64
}

func New(baseURL string, timeout time.Duration, maxResponseBytes int64) (*Client, error) {
	parsed, err := url.Parse(baseURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.Hostname() == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.Opaque != "" || (parsed.Path != "" && parsed.Path != "/") {
		return nil, errors.New("pricing API base URL must be an HTTP(S) origin without credentials, query, fragment, or path")
	}
	if port := parsed.Port(); port != "" {
		portNumber, portErr := strconv.Atoi(port)
		if portErr != nil || portNumber < 1 || portNumber > 65535 {
			return nil, errors.New("pricing API base URL contains an invalid port")
		}
	}
	if timeout < minimumHTTPTimeout || timeout > maximumHTTPTimeout {
		return nil, fmt.Errorf("pricing API HTTP timeout must be from %s to %s", minimumHTTPTimeout, maximumHTTPTimeout)
	}
	if maxResponseBytes < minimumResponseSize || maxResponseBytes > maximumResponseSize {
		return nil, fmt.Errorf("pricing API maximum response size must be from %d to %d bytes", minimumResponseSize, maximumResponseSize)
	}
	parsed.Path = quoteEndpoint
	parsed.RawPath = ""
	var transport http.RoundTripper = http.DefaultTransport
	if defaultTransport, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = defaultTransport.Clone()
	}
	client := &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return &Client{endpoint: parsed.String(), http: client, maxResponseBytes: maxResponseBytes}, nil
}

func (c *Client) Quote(ctx context.Context, request pricingcontract.QuoteRequest, idempotencyKey string) (pricingcontract.QuoteResponse, error) {
	var empty pricingcontract.QuoteResponse
	if err := validateRequest(request); err != nil {
		return empty, &ClientError{Kind: ErrorInvalidRequest}
	}
	expectedKey, err := pricingcontract.IdempotencyKey(request)
	if err != nil || idempotencyKey == "" || idempotencyKey != expectedKey {
		return empty, &ClientError{Kind: ErrorInvalidRequest}
	}
	body, err := json.Marshal(request)
	if err != nil {
		return empty, &ClientError{Kind: ErrorInvalidRequest}
	}
	callCtx, cancel := context.WithTimeout(ctx, c.http.Timeout)
	defer cancel()
	httpRequest, err := http.NewRequestWithContext(callCtx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return empty, &ClientError{Kind: ErrorInvalidRequest}
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Accept", "application/json")
	httpRequest.Header.Set("Idempotency-Key", idempotencyKey)

	response, err := c.http.Do(httpRequest)
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			return empty, &ClientError{Kind: ErrorCancelled}
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(callCtx.Err(), context.DeadlineExceeded) || isTimeout(err) {
			return empty, &ClientError{Kind: ErrorTimeout, Retryable: true}
		}
		return empty, &ClientError{Kind: ErrorTransport, Retryable: true}
	}
	defer response.Body.Close()
	responseBytes, err := io.ReadAll(io.LimitReader(response.Body, c.maxResponseBytes+1))
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			return empty, &ClientError{Kind: ErrorCancelled}
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(callCtx.Err(), context.DeadlineExceeded) || isTimeout(err) {
			return empty, &ClientError{Kind: ErrorTimeout, Retryable: true}
		}
		return empty, &ClientError{Kind: ErrorTransport, Retryable: true}
	}
	if int64(len(responseBytes)) > c.maxResponseBytes {
		return empty, &ClientError{Kind: ErrorMalformedResponse, HTTPStatus: response.StatusCode}
	}
	mediaType, _, mediaErr := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if mediaErr != nil || mediaType != "application/json" {
		return empty, &ClientError{Kind: ErrorMalformedResponse, HTTPStatus: response.StatusCode}
	}
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return empty, classifyAPIError(response.StatusCode, responseBytes)
	}
	var quote pricingcontract.QuoteResponse
	if err := decodeSingleJSON(responseBytes, &quote); err != nil || validateResponse(request, quote) != nil {
		return empty, &ClientError{Kind: ErrorMalformedResponse, HTTPStatus: response.StatusCode}
	}
	return quote, nil
}

func classifyAPIError(status int, body []byte) *ClientError {
	var envelope pricingcontract.ErrorEnvelope
	if err := decodeSingleJSON(body, &envelope); err != nil || !validAPIErrorCode(envelope.Error.Code) || strings.TrimSpace(envelope.Error.Message) == "" || len(envelope.Error.Message) > 1000 {
		return &ClientError{Kind: ErrorMalformedResponse, HTTPStatus: status}
	}
	if envelope.Error.Retryable {
		return &ClientError{Kind: ErrorRetryableAPI, Code: envelope.Error.Code, HTTPStatus: status, Retryable: true}
	}
	return &ClientError{Kind: ErrorPermanentAPI, Code: envelope.Error.Code, HTTPStatus: status}
}

func validAPIErrorCode(code string) bool {
	if code == "" || len(code) > 100 {
		return false
	}
	for _, r := range code {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '_' || r == '-' || r == '.') {
			return false
		}
	}
	return true
}

func validateRequest(request pricingcontract.QuoteRequest) error {
	if !uuidPattern.MatchString(request.OrderID) || !uuidPattern.MatchString(request.PricingAttemptID) || request.Currency != "INR" || len(request.Items) == 0 || len(request.Items) > 100 {
		return errors.New("invalid quote request")
	}
	seen := make(map[int64]struct{}, len(request.Items))
	for _, item := range request.Items {
		if item.LineNumber <= 0 || item.Quantity <= 0 || item.SKU == "" || strings.TrimSpace(item.SKU) != item.SKU || len(item.SKU) > 100 {
			return errors.New("invalid quote request")
		}
		if _, exists := seen[item.LineNumber]; exists {
			return errors.New("invalid quote request")
		}
		seen[item.LineNumber] = struct{}{}
	}
	return nil
}

func validateResponse(request pricingcontract.QuoteRequest, response pricingcontract.QuoteResponse) error {
	if response.OrderID != request.OrderID || response.PricingAttemptID != request.PricingAttemptID || response.Currency != "INR" {
		return errors.New("quote identity mismatch")
	}
	if response.CatalogVersion == "" || strings.TrimSpace(response.CatalogVersion) != response.CatalogVersion || len(response.CatalogVersion) > 100 {
		return errors.New("invalid catalog version")
	}
	if response.QuoteID != expectedQuoteID(request.PricingAttemptID) || len(response.Items) != len(request.Items) || response.TotalPaise <= 0 {
		return errors.New("invalid quote summary")
	}
	requested := make(map[int64]pricingcontract.QuoteItem, len(request.Items))
	for _, item := range request.Items {
		requested[item.LineNumber] = item
	}
	seen := make(map[int64]struct{}, len(response.Items))
	var total int64
	for _, item := range response.Items {
		original, exists := requested[item.LineNumber]
		if !exists || item.SKU != original.SKU || item.Quantity != original.Quantity || item.UnitPricePaise <= 0 || item.LineTotalPaise <= 0 || item.UnitPricePaise > math.MaxInt64/item.Quantity {
			return errors.New("invalid quote line")
		}
		if _, exists := seen[item.LineNumber]; exists {
			return errors.New("duplicate quote line")
		}
		seen[item.LineNumber] = struct{}{}
		lineTotal := item.UnitPricePaise * item.Quantity
		if item.LineTotalPaise != lineTotal || total > math.MaxInt64-lineTotal {
			return errors.New("invalid quote arithmetic")
		}
		total += lineTotal
	}
	if total != response.TotalPaise {
		return errors.New("quote total does not match line totals")
	}
	return nil
}

func expectedQuoteID(attemptID string) string {
	digest := sha256.Sum256([]byte("orderflow-quote-v1:" + strings.ToLower(attemptID)))
	return "quote-" + hex.EncodeToString(digest[:])
}

func decodeSingleJSON(body []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("response must contain exactly one JSON value")
	}
	return nil
}

func isTimeout(err error) bool {
	var networkError net.Error
	return errors.As(err, &networkError) && networkError.Timeout()
}
