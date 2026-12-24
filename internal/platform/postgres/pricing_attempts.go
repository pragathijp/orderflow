package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/pricingcontract"
)

var (
	ErrPricingAttemptConflict = errors.New("pricing attempt request conflicts with its durable record")
	ErrPricingOrderConflict   = errors.New("order state or version conflicts with pricing start")
	ErrDispatchInFlight       = errors.New("pricing dispatch is already unresolved for this claim")
	ErrDispatchLimit          = errors.New("pricing dispatch limit has been reached")
	ErrAttemptOutcomeReady    = errors.New("pricing attempt already has a durable outcome")
	ErrPricingOutcomeConflict = errors.New("pricing outcome conflicts with its durable record")
	ErrInvalidFailureCode     = errors.New("pricing terminal failure code is not supported")
	ErrRetryNotExhausted      = errors.New("pricing retry budget has not been exhausted")
)

const (
	PricingFailureUnknownSKU          = "unknown_sku"
	PricingFailureArithmeticOverflow  = "arithmetic_overflow"
	PricingFailurePermanentAPI        = "pricing_api_permanent_failure"
	PricingFailureRetriesExhausted    = "pricing_retry_exhausted"
	PricingTransientTransport         = "pricing_api_transport_error"
	PricingTransientTimeout           = "pricing_api_timeout"
	PricingTransientRetryableResponse = "pricing_api_retryable_error"
)

type PricingAttempt struct {
	ID                  string
	OrderID             string
	SourceMessageID     string
	Request             pricingcontract.QuoteRequest
	RequestHash         []byte
	IdempotencyKey      string
	RequestAttemptCount int
	Status              string
	DispatchInFlight    bool
	DispatchClaimToken  string
	ResponsePayload     json.RawMessage
	TerminalFailureCode string
	CatalogVersion      string
	LastErrorCode       string
}

type PricingAttempts struct {
	pool         *pgxpool.Pool
	queryTimeout time.Duration
}

func NewPricingAttempts(pool *pgxpool.Pool, queryTimeout time.Duration) *PricingAttempts {
	return &PricingAttempts{pool: pool, queryTimeout: queryTimeout}
}

// Ensure atomically moves an order from PENDING/version 1 to PRICING/version 2
// while creating or verifying its logical attempt. Reprocessing an already
// started order is idempotent when its existing attempt identity still matches.
func (p *PricingAttempts) Ensure(ctx context.Context, claim InboxClaim) (PricingAttempt, error) {
	ctx, cancel := boundedContext(ctx, p.queryTimeout)
	defer cancel()
	if claim.Event.Type != "order.created" || claim.Event.Aggregate.Type != "order" || claim.Event.Aggregate.ID == "" || claim.Event.Aggregate.Version != 1 || claim.MessageID != claim.Event.ID {
		return PricingAttempt{}, errors.New("pricing attempt requires a matching order.created inbox claim")
	}
	var data domain.OrderCreatedData
	if err := json.Unmarshal(claim.Event.Data, &data); err != nil || data.OrderID != claim.Event.Aggregate.ID || len(data.Items) == 0 || len(data.Items) > 100 {
		return PricingAttempt{}, errors.New("pricing attempt requires valid order.created data")
	}
	if data.Currency != "INR" {
		return PricingAttempt{}, errors.New("pricing attempts support INR only")
	}
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return PricingAttempt{}, fmt.Errorf("begin pricing attempt transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := verifyClaimTx(ctx, tx, claim); err != nil {
		return PricingAttempt{}, err
	}
	var orderState string
	var orderVersion int64
	err = tx.QueryRow(ctx, `SELECT state,aggregate_version FROM orders WHERE id=$1 FOR UPDATE`, data.OrderID).Scan(&orderState, &orderVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return PricingAttempt{}, ErrNotFound
	}
	if err != nil {
		return PricingAttempt{}, fmt.Errorf("lock order for pricing start: %w", err)
	}
	if !((orderState == "PENDING" && orderVersion == 1) || (orderState == "PRICING" && orderVersion == 2)) {
		return PricingAttempt{}, ErrPricingOrderConflict
	}
	var attemptID string
	err = tx.QueryRow(ctx, `SELECT id::text FROM pricing_attempts WHERE order_id=$1 AND source_message_id=$2 FOR UPDATE`, data.OrderID, claim.Event.ID).Scan(&attemptID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return PricingAttempt{}, fmt.Errorf("read pricing attempt: %w", err)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		if orderState != "PENDING" {
			return PricingAttempt{}, ErrPricingOrderConflict
		}
		attemptID, err = domain.NewID()
		if err != nil {
			return PricingAttempt{}, err
		}
	}
	request := quoteRequest(data, attemptID)
	requestHash, err := canonicalRequestHash(request)
	if err != nil {
		return PricingAttempt{}, err
	}
	key, err := pricingcontract.IdempotencyKey(request)
	if err != nil {
		return PricingAttempt{}, fmt.Errorf("compute pricing idempotency key: %w", err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO pricing_attempts(id,order_id,source_message_id,request_hash,idempotency_key,status)
		VALUES($1,$2,$3,$4,$5,'PENDING') ON CONFLICT(order_id,source_message_id) DO NOTHING`, attemptID, data.OrderID, claim.Event.ID, requestHash, key)
	if err != nil {
		return PricingAttempt{}, fmt.Errorf("insert pricing attempt: %w", err)
	}
	attempt, err := scanPricingAttempt(tx.QueryRow(ctx, `SELECT id::text,order_id::text,source_message_id::text,request_hash,idempotency_key,request_attempt_count,status,dispatch_in_flight,COALESCE(dispatch_claim_token::text,''),response_payload::text,COALESCE(terminal_failure_code,''),COALESCE(catalog_version,''),COALESCE(last_error_code,'') FROM pricing_attempts WHERE order_id=$1 AND source_message_id=$2 FOR UPDATE`, data.OrderID, claim.Event.ID))
	if err != nil {
		return PricingAttempt{}, fmt.Errorf("load pricing attempt: %w", err)
	}
	attempt.Request = quoteRequest(data, attempt.ID)
	wantHash, err := canonicalRequestHash(attempt.Request)
	if err != nil {
		return PricingAttempt{}, err
	}
	wantKey, err := pricingcontract.IdempotencyKey(attempt.Request)
	if err != nil {
		return PricingAttempt{}, err
	}
	if !equalBytes(attempt.RequestHash, wantHash) || attempt.IdempotencyKey != wantKey {
		return PricingAttempt{}, ErrPricingAttemptConflict
	}
	if attempt.Status == "SUCCEEDED" || attempt.Status == "FAILED" {
		return PricingAttempt{}, ErrPricingOrderConflict
	}
	if orderState == "PENDING" {
		tag, err := tx.Exec(ctx, `UPDATE orders SET state='PRICING',aggregate_version=2,updated_at=now() WHERE id=$1 AND state='PENDING' AND aggregate_version=1`, data.OrderID)
		if err != nil {
			return PricingAttempt{}, fmt.Errorf("transition order to PRICING: %w", err)
		}
		if tag.RowsAffected() != 1 {
			return PricingAttempt{}, ErrPricingOrderConflict
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return PricingAttempt{}, fmt.Errorf("commit pricing start and attempt: %w", err)
	}
	return attempt, nil
}

// AuthorizeDispatch increments the durable dispatch count before an HTTP call.
// A different live claim may reclaim an unresolved prior dispatch; the same
// claim cannot authorize a second concurrent dispatch.
func (p *PricingAttempts) AuthorizeDispatch(ctx context.Context, claim InboxClaim, attemptID string, maximumDispatches int) (int, error) {
	if maximumDispatches < 1 {
		return 0, errors.New("maximum pricing dispatches must be positive")
	}
	ctx, cancel := boundedContext(ctx, p.queryTimeout)
	defer cancel()
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return 0, fmt.Errorf("begin dispatch authorization: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := verifyClaimTx(ctx, tx, claim); err != nil {
		return 0, err
	}
	var orderID, sourceMessageID, status, dispatchToken string
	var count int
	var inFlight bool
	err = tx.QueryRow(ctx, `SELECT order_id::text,source_message_id::text,status,request_attempt_count,dispatch_in_flight,COALESCE(dispatch_claim_token::text,'') FROM pricing_attempts WHERE id=$1 FOR UPDATE`, attemptID).Scan(&orderID, &sourceMessageID, &status, &count, &inFlight, &dispatchToken)
	if err != nil {
		return 0, fmt.Errorf("lock pricing attempt for dispatch: %w", err)
	}
	if orderID != claim.Event.Aggregate.ID || sourceMessageID != claim.Event.ID {
		return 0, ErrPricingAttemptConflict
	}
	if status != "PENDING" {
		return 0, ErrAttemptOutcomeReady
	}
	if inFlight && dispatchToken == claim.ClaimToken {
		return 0, ErrDispatchInFlight
	}
	if count >= maximumDispatches {
		return 0, ErrDispatchLimit
	}
	var nextCount int
	err = tx.QueryRow(ctx, `UPDATE pricing_attempts SET request_attempt_count=request_attempt_count+1,dispatch_in_flight=true,dispatch_claim_token=$2,updated_at=now() WHERE id=$1 AND status='PENDING' AND request_attempt_count < $3 RETURNING request_attempt_count`, attemptID, claim.ClaimToken, maximumDispatches).Scan(&nextCount)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrDispatchLimit
	}
	if err != nil {
		return 0, fmt.Errorf("increment pricing dispatch count: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit dispatch authorization: %w", err)
	}
	return nextCount, nil
}

// StageResponse durably stores a response validated by pricingclient. It does
// not complete the inbox or transition the order; B3 owns those transactions.
func (p *PricingAttempts) StageResponse(ctx context.Context, claim InboxClaim, attemptID string, response pricingcontract.QuoteResponse) error {
	ctx, cancel := boundedContext(ctx, p.queryTimeout)
	defer cancel()
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin pricing response staging: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := verifyClaimTx(ctx, tx, claim); err != nil {
		return err
	}
	attempt, err := lockPricingAttempt(ctx, tx, attemptID)
	if err != nil {
		return err
	}
	if attempt.OrderID != claim.Event.Aggregate.ID || attempt.SourceMessageID != claim.Event.ID {
		return ErrPricingAttemptConflict
	}
	if err := validateStagedResponse(claim, attempt, response); err != nil {
		return err
	}
	encoded, err := json.Marshal(response)
	if err != nil {
		return fmt.Errorf("encode pricing response: %w", err)
	}
	if attempt.Status == "RESPONSE_READY" {
		var prior pricingcontract.QuoteResponse
		if json.Unmarshal(attempt.ResponsePayload, &prior) == nil && reflect.DeepEqual(prior, response) {
			return tx.Commit(ctx)
		}
		return ErrPricingOutcomeConflict
	}
	if attempt.Status != "PENDING" || !attempt.DispatchInFlight || attempt.DispatchClaimToken != claim.ClaimToken {
		return ErrClaimLost
	}
	tag, err := tx.Exec(ctx, `UPDATE pricing_attempts SET status='RESPONSE_READY',response_payload=$2::jsonb,catalog_version=$3,dispatch_in_flight=false,dispatch_claim_token=NULL,last_error_code=NULL,updated_at=now() WHERE id=$1 AND status='PENDING' AND dispatch_in_flight=true AND dispatch_claim_token=$4`, attemptID, encoded, response.CatalogVersion, claim.ClaimToken)
	if err != nil {
		return fmt.Errorf("stage pricing response: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrClaimLost
	}
	return tx.Commit(ctx)
}

// StageFailure stores only a stable allowlisted code, never an API message.
func (p *PricingAttempts) StageFailure(ctx context.Context, claim InboxClaim, attemptID, failureCode string, maximumDispatches int) error {
	if !validTerminalFailureCode(failureCode) {
		return ErrInvalidFailureCode
	}
	if maximumDispatches < 1 {
		return errors.New("maximum pricing dispatches must be positive")
	}
	ctx, cancel := boundedContext(ctx, p.queryTimeout)
	defer cancel()
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin pricing failure staging: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := verifyClaimTx(ctx, tx, claim); err != nil {
		return err
	}
	attempt, err := lockPricingAttempt(ctx, tx, attemptID)
	if err != nil {
		return err
	}
	if attempt.OrderID != claim.Event.Aggregate.ID || attempt.SourceMessageID != claim.Event.ID {
		return ErrPricingAttemptConflict
	}
	if attempt.Status == "FAILURE_READY" {
		if attempt.TerminalFailureCode == failureCode {
			return tx.Commit(ctx)
		}
		return ErrPricingOutcomeConflict
	}
	if attempt.Status != "PENDING" {
		return ErrClaimLost
	}
	if failureCode == PricingFailureRetriesExhausted {
		if attempt.RequestAttemptCount < maximumDispatches {
			return ErrRetryNotExhausted
		}
	} else if attempt.DispatchInFlight && attempt.DispatchClaimToken != claim.ClaimToken {
		return ErrClaimLost
	}
	tag, err := tx.Exec(ctx, `UPDATE pricing_attempts SET status='FAILURE_READY',terminal_failure_code=$2,dispatch_in_flight=false,dispatch_claim_token=NULL,last_error_code=$2,updated_at=now() WHERE id=$1 AND status='PENDING'`, attemptID, failureCode)
	if err != nil {
		return fmt.Errorf("stage pricing failure: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrClaimLost
	}
	return tx.Commit(ctx)
}

// RecordTransientFailureTx is used inside Inbox.RetryWith. If either update
// fails, the transaction preserves both the prior dispatch state and claim.
func (p *PricingAttempts) RecordTransientFailureTx(ctx context.Context, tx pgx.Tx, claim InboxClaim, attemptID, stableErrorCode string) error {
	if stableErrorCode != PricingTransientTransport && stableErrorCode != PricingTransientTimeout && stableErrorCode != PricingTransientRetryableResponse {
		return errors.New("transient pricing error code is not supported")
	}
	if err := verifyClaimTx(ctx, tx, claim); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE pricing_attempts SET dispatch_in_flight=false,dispatch_claim_token=NULL,last_error_code=$4,updated_at=now() WHERE id=$1 AND order_id=$2 AND source_message_id=$3 AND status='PENDING' AND dispatch_in_flight=true AND dispatch_claim_token=$5`, attemptID, claim.Event.Aggregate.ID, claim.Event.ID, stableErrorCode, claim.ClaimToken)
	if err != nil {
		return fmt.Errorf("record transient pricing failure: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrClaimLost
	}
	return nil
}

func (p *PricingAttempts) Load(ctx context.Context, claim InboxClaim, attemptID string) (PricingAttempt, error) {
	ctx, cancel := boundedContext(ctx, p.queryTimeout)
	defer cancel()
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return PricingAttempt{}, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := verifyClaimTx(ctx, tx, claim); err != nil {
		return PricingAttempt{}, err
	}
	attempt, err := scanPricingAttempt(tx.QueryRow(ctx, `SELECT id::text,order_id::text,source_message_id::text,request_hash,idempotency_key,request_attempt_count,status,dispatch_in_flight,COALESCE(dispatch_claim_token::text,''),response_payload::text,COALESCE(terminal_failure_code,''),COALESCE(catalog_version,''),COALESCE(last_error_code,'') FROM pricing_attempts WHERE id=$1`, attemptID))
	if err != nil {
		return PricingAttempt{}, err
	}
	if attempt.OrderID != claim.Event.Aggregate.ID || attempt.SourceMessageID != claim.Event.ID {
		return PricingAttempt{}, ErrPricingAttemptConflict
	}
	if err := tx.Commit(ctx); err != nil {
		return PricingAttempt{}, err
	}
	return attempt, nil
}

func lockPricingAttempt(ctx context.Context, tx pgx.Tx, attemptID string) (PricingAttempt, error) {
	attempt, err := scanPricingAttempt(tx.QueryRow(ctx, `SELECT id::text,order_id::text,source_message_id::text,request_hash,idempotency_key,request_attempt_count,status,dispatch_in_flight,COALESCE(dispatch_claim_token::text,''),response_payload::text,COALESCE(terminal_failure_code,''),COALESCE(catalog_version,''),COALESCE(last_error_code,'') FROM pricing_attempts WHERE id=$1 FOR UPDATE`, attemptID))
	if errors.Is(err, pgx.ErrNoRows) {
		return PricingAttempt{}, ErrNotFound
	}
	return attempt, err
}

func scanPricingAttempt(row pgx.Row) (PricingAttempt, error) {
	var attempt PricingAttempt
	var response pgtype.Text
	err := row.Scan(&attempt.ID, &attempt.OrderID, &attempt.SourceMessageID, &attempt.RequestHash, &attempt.IdempotencyKey, &attempt.RequestAttemptCount, &attempt.Status, &attempt.DispatchInFlight, &attempt.DispatchClaimToken, &response, &attempt.TerminalFailureCode, &attempt.CatalogVersion, &attempt.LastErrorCode)
	if err != nil {
		return PricingAttempt{}, err
	}
	if response.Valid {
		attempt.ResponsePayload = json.RawMessage(response.String)
	}
	return attempt, nil
}

func quoteRequest(data domain.OrderCreatedData, attemptID string) pricingcontract.QuoteRequest {
	items := make([]pricingcontract.QuoteItem, len(data.Items))
	for index, item := range data.Items {
		items[index] = pricingcontract.QuoteItem{LineNumber: int64(index + 1), SKU: item.SKU, Quantity: item.Quantity}
	}
	return pricingcontract.QuoteRequest{OrderID: data.OrderID, PricingAttemptID: attemptID, Currency: data.Currency, Items: items}
}

func canonicalRequestHash(request pricingcontract.QuoteRequest) ([]byte, error) {
	canonical := request
	canonical.Items = append([]pricingcontract.QuoteItem(nil), request.Items...)
	sort.Slice(canonical.Items, func(i, j int) bool { return canonical.Items[i].LineNumber < canonical.Items[j].LineNumber })
	encoded, err := json.Marshal(canonical)
	if err != nil {
		return nil, fmt.Errorf("encode canonical pricing request: %w", err)
	}
	digest := sha256.Sum256(encoded)
	return digest[:], nil
}

func validTerminalFailureCode(code string) bool {
	switch code {
	case PricingFailureUnknownSKU, PricingFailureArithmeticOverflow, PricingFailurePermanentAPI, PricingFailureRetriesExhausted:
		return true
	default:
		return false
	}
}

func StablePermanentPricingFailure(apiCode string) string {
	switch apiCode {
	case PricingFailureUnknownSKU, PricingFailureArithmeticOverflow:
		return apiCode
	default:
		return PricingFailurePermanentAPI
	}
}

func validateStagedResponse(claim InboxClaim, attempt PricingAttempt, response pricingcontract.QuoteResponse) error {
	var data domain.OrderCreatedData
	if err := json.Unmarshal(claim.Event.Data, &data); err != nil {
		return err
	}
	digest := sha256.Sum256([]byte("orderflow-quote-v1:" + strings.ToLower(attempt.ID)))
	expectedQuoteID := "quote-" + hex.EncodeToString(digest[:])
	if response.OrderID != data.OrderID || response.PricingAttemptID != attempt.ID || response.Currency != "INR" || response.CatalogVersion == "" || strings.TrimSpace(response.CatalogVersion) != response.CatalogVersion || len(response.CatalogVersion) > 100 || response.QuoteID != expectedQuoteID || len(response.Items) != len(data.Items) || response.TotalPaise <= 0 {
		return ErrPricingOutcomeConflict
	}
	var total int64
	for index, item := range response.Items {
		original := data.Items[index]
		if original.Quantity <= 0 || item.Quantity <= 0 {
			return ErrPricingOutcomeConflict
		}
		if item.LineNumber != int64(index+1) || item.SKU != original.SKU || item.Quantity != original.Quantity || item.UnitPricePaise <= 0 || item.UnitPricePaise > math.MaxInt64/item.Quantity || item.LineTotalPaise != item.UnitPricePaise*item.Quantity || total > math.MaxInt64-item.LineTotalPaise {
			return ErrPricingOutcomeConflict
		}
		total += item.LineTotalPaise
	}
	if total != response.TotalPaise {
		return ErrPricingOutcomeConflict
	}
	return nil
}
