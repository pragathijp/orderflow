package postgres_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/eventcontract"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
	"github.com/pragathijp/orderflow/internal/pricingcontract"
)

func TestPostgresPricingAttemptRecoveryAndDispatchFencing(t *testing.T) {
	pool, inbox, attempts, claim := newPricingClaim(t, "SKU-ATTEMPT")
	ctx := context.Background()
	first, err := attempts.Ensure(ctx, claim)
	if err != nil {
		t.Fatal(err)
	}
	second, err := attempts.Ensure(ctx, claim)
	if err != nil {
		t.Fatal(err)
	}
	if first.ID != second.ID || first.IdempotencyKey != second.IdempotencyKey || !bytes.Equal(first.RequestHash, second.RequestHash) {
		t.Fatalf("attempt identity changed on recovery: first=%#v second=%#v", first, second)
	}
	if want, err := pricingcontract.IdempotencyKey(first.Request); err != nil || want != first.IdempotencyKey {
		t.Fatalf("durable key=%q want=%q err=%v", first.IdempotencyKey, want, err)
	}
	if claim.Attempt != 1 {
		t.Fatalf("initial inbox claim attempt=%d, want 1", claim.Attempt)
	}
	if count, err := attempts.AuthorizeDispatch(ctx, claim, first.ID, 3); err != nil || count != 1 {
		t.Fatalf("first dispatch count=%d err=%v", count, err)
	}
	if _, err := attempts.AuthorizeDispatch(ctx, claim, first.ID, 3); !errors.Is(err, postgres.ErrDispatchInFlight) {
		t.Fatalf("same claim reauthorized unresolved request: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE processed_messages SET lease_expires_at=now()-interval '1 second' WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := inbox.Claim(ctx, claim.ConsumerName, 1, time.Minute)
	if err != nil || len(reclaimed) != 1 || reclaimed[0].Attempt != 2 {
		t.Fatalf("reclaimed claim=%#v err=%v", reclaimed, err)
	}
	recovered, err := attempts.Ensure(ctx, reclaimed[0])
	if err != nil || recovered.ID != first.ID || recovered.IdempotencyKey != first.IdempotencyKey || !bytes.Equal(recovered.RequestHash, first.RequestHash) || recovered.RequestAttemptCount != 1 {
		t.Fatalf("recovered attempt=%#v err=%v", recovered, err)
	}
	if count, err := attempts.AuthorizeDispatch(ctx, reclaimed[0], first.ID, 3); err != nil || count != 2 {
		t.Fatalf("reclaimed dispatch count=%d err=%v", count, err)
	}
	if _, err := attempts.AuthorizeDispatch(ctx, claim, first.ID, 3); !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("stale claim authorized a dispatch: %v", err)
	}
	response := testPricingResponse(recovered.Request)
	if err := attempts.StageResponse(ctx, claim, first.ID, response); !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("stale claim staged a response: %v", err)
	}
	if err := attempts.StageResponse(ctx, reclaimed[0], first.ID, response); err != nil {
		t.Fatal(err)
	}
	ready, err := attempts.Load(ctx, reclaimed[0], first.ID)
	if err != nil {
		t.Fatal(err)
	}
	var staged pricingcontract.QuoteResponse
	if ready.Status != "RESPONSE_READY" || ready.DispatchInFlight || ready.DispatchClaimToken != "" || ready.RequestAttemptCount != 2 || json.Unmarshal(ready.ResponsePayload, &staged) != nil || staged.TotalPaise != response.TotalPaise {
		t.Fatalf("unexpected staged response state: %#v staged=%#v", ready, staged)
	}
	if err := attempts.StageResponse(ctx, reclaimed[0], first.ID, response); err != nil {
		t.Fatalf("idempotent response staging failed: %v", err)
	}
	wrongOwner := reclaimed[0]
	wrongOwner.Event.Aggregate.ID = "00000000-0000-0000-0000-000000000001"
	if err := attempts.StageResponse(ctx, wrongOwner, first.ID, response); !errors.Is(err, postgres.ErrPricingAttemptConflict) {
		t.Fatalf("response staging accepted an attempt owned by another aggregate: %v", err)
	}
}

func TestPostgresPricingResponseRejectsInvalidQuantities(t *testing.T) {
	for _, side := range []string{"source", "response"} {
		for _, quantity := range []int64{0, -1} {
			t.Run(side+"-"+strconv.FormatInt(quantity, 10), func(t *testing.T) {
				_, _, attempts, claim := newPricingClaim(t, "SKU-INVALID-QUANTITY")
				attempt, err := attempts.Ensure(context.Background(), claim)
				if err != nil {
					t.Fatal(err)
				}
				response := testPricingResponse(attempt.Request)
				if side == "source" {
					var data domain.OrderCreatedData
					if err := json.Unmarshal(claim.Event.Data, &data); err != nil {
						t.Fatal(err)
					}
					data.Items[0].Quantity = quantity
					claim.Event.Data, err = json.Marshal(data)
					if err != nil {
						t.Fatal(err)
					}
				} else {
					response.Items[0].Quantity = quantity
					response.Items[0].LineTotalPaise = 0
					response.TotalPaise = 1 // Ensure validation reaches the quantity arithmetic guard.
				}
				if err := attempts.StageResponse(context.Background(), claim, attempt.ID, response); !errors.Is(err, postgres.ErrPricingOutcomeConflict) {
					t.Fatalf("invalid %s quantity %d was not rejected: %v", side, quantity, err)
				}
			})
		}
	}
}

func TestPostgresInboxRejectsInconsistentClaimIdentity(t *testing.T) {
	_, inbox, _, claim := newPricingClaim(t, "SKU-CLAIM-IDENTITY")
	claim.MessageID = "00000000-0000-0000-0000-000000000002"
	if err := inbox.Retry(context.Background(), claim, 0, errors.New("must not mutate claim")); !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("inconsistent message/event identity was accepted: %v", err)
	}
}

func TestPostgresPricingAttemptRejectsRequestHashConflict(t *testing.T) {
	_, _, attempts, claim := newPricingClaim(t, "SKU-HASH")
	first, err := attempts.Ensure(context.Background(), claim)
	if err != nil {
		t.Fatal(err)
	}
	var data domain.OrderCreatedData
	if err := json.Unmarshal(claim.Event.Data, &data); err != nil {
		t.Fatal(err)
	}
	data.Items[0].Quantity++
	claim.Event.Data, _ = json.Marshal(data)
	if _, err := attempts.Ensure(context.Background(), claim); !errors.Is(err, postgres.ErrPricingAttemptConflict) {
		t.Fatalf("changed request was accepted for attempt %s: %v", first.ID, err)
	}
}

func TestPostgresPricingDispatchCountIsSeparateFromInboxClaims(t *testing.T) {
	_, inbox, attempts, claim := newPricingClaim(t, "SKU-SEPARATE-COUNTS")
	attempt, err := attempts.Ensure(context.Background(), claim)
	if err != nil {
		t.Fatal(err)
	}
	if err := inbox.Retry(context.Background(), claim, 0, errors.New("claim recovery without dispatch")); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := inbox.Claim(context.Background(), claim.ConsumerName, 1, time.Minute)
	if err != nil || len(reclaimed) != 1 || reclaimed[0].Attempt != 2 {
		t.Fatalf("second inbox claim=%#v err=%v", reclaimed, err)
	}
	before, err := attempts.Load(context.Background(), reclaimed[0], attempt.ID)
	if err != nil || before.RequestAttemptCount != 0 {
		t.Fatalf("inbox claim changed HTTP count: attempt=%#v err=%v", before, err)
	}
	if count, err := attempts.AuthorizeDispatch(context.Background(), reclaimed[0], attempt.ID, 3); err != nil || count != 1 {
		t.Fatalf("dispatch count=%d err=%v; inbox claim attempt=%d", count, err, reclaimed[0].Attempt)
	}
}

func TestPostgresPricingAttemptStrictDispatchLimitAndFailureStaging(t *testing.T) {
	pool, inbox, attempts, claim := newPricingClaim(t, "SKU-LIMIT")
	ctx := context.Background()
	attempt, err := attempts.Ensure(ctx, claim)
	if err != nil {
		t.Fatal(err)
	}
	if count, err := attempts.AuthorizeDispatch(ctx, claim, attempt.ID, 1); err != nil || count != 1 {
		t.Fatalf("first dispatch count=%d err=%v", count, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE processed_messages SET lease_expires_at=now()-interval '1 second' WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := inbox.Claim(ctx, claim.ConsumerName, 1, time.Minute)
	if err != nil || len(reclaimed) != 1 {
		t.Fatalf("reclaimed claim=%#v err=%v", reclaimed, err)
	}
	if _, err := attempts.AuthorizeDispatch(ctx, reclaimed[0], attempt.ID, 1); !errors.Is(err, postgres.ErrDispatchLimit) {
		t.Fatalf("dispatch exceeded strict limit: %v", err)
	}
	if err := attempts.StageFailure(ctx, reclaimed[0], attempt.ID, postgres.PricingFailureRetriesExhausted, 1); err != nil {
		t.Fatal(err)
	}
	ready, err := attempts.Load(ctx, reclaimed[0], attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	if ready.Status != "FAILURE_READY" || ready.TerminalFailureCode != "pricing_retry_exhausted" || ready.RequestAttemptCount != 1 || ready.DispatchInFlight {
		t.Fatalf("unexpected exhausted attempt: %#v", ready)
	}
	if err := attempts.StageFailure(ctx, reclaimed[0], attempt.ID, "external message says failed", 1); !errors.Is(err, postgres.ErrInvalidFailureCode) {
		t.Fatalf("arbitrary failure message was accepted as code: %v", err)
	}
	if postgres.StablePermanentPricingFailure("unknown_sku") != postgres.PricingFailureUnknownSKU || postgres.StablePermanentPricingFailure("arithmetic_overflow") != postgres.PricingFailureArithmeticOverflow || postgres.StablePermanentPricingFailure("untrusted message") != postgres.PricingFailurePermanentAPI {
		t.Fatal("permanent API error mapping is not stable")
	}
}

func TestPostgresTransientFailureAndInboxRetryAreAtomic(t *testing.T) {
	pool, inbox, attempts, claim := newPricingClaim(t, "SKU-RETRY")
	ctx := context.Background()
	attempt, err := attempts.Ensure(ctx, claim)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := attempts.AuthorizeDispatch(ctx, claim, attempt.ID, 3); err != nil {
		t.Fatal(err)
	}
	forced := errors.New("force retry transaction rollback")
	err = inbox.RetryWith(ctx, claim, 0, errors.New("retryable transport error"), func(ctx context.Context, tx pgx.Tx) error {
		if err := attempts.RecordTransientFailureTx(ctx, tx, claim, attempt.ID, postgres.PricingTransientTransport); err != nil {
			return err
		}
		return forced
	})
	if !errors.Is(err, forced) {
		t.Fatalf("RetryWith err=%v, want forced rollback", err)
	}
	var status string
	var inFlight bool
	var count int
	var dispatchTokenIsNull bool
	var lastErrorCode string
	if err := pool.QueryRow(ctx, `SELECT p.status,a.dispatch_in_flight,a.request_attempt_count FROM processed_messages p JOIN pricing_attempts a ON a.order_id=p.aggregate_id WHERE p.consumer_name=$1 AND p.message_id=$2`, claim.ConsumerName, claim.MessageID).Scan(&status, &inFlight, &count); err != nil {
		t.Fatal(err)
	}
	if status != "PROCESSING" || !inFlight || count != 1 {
		t.Fatalf("failed retry transaction changed durable state: status=%s in_flight=%v count=%d", status, inFlight, count)
	}
	if err := inbox.RetryWith(ctx, claim, 0, errors.New("retryable transport error"), func(ctx context.Context, tx pgx.Tx) error {
		return attempts.RecordTransientFailureTx(ctx, tx, claim, attempt.ID, postgres.PricingTransientTransport)
	}); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT p.status,a.dispatch_in_flight,a.dispatch_claim_token IS NULL,a.request_attempt_count,a.last_error_code FROM processed_messages p JOIN pricing_attempts a ON a.order_id=p.aggregate_id WHERE p.consumer_name=$1 AND p.message_id=$2`, claim.ConsumerName, claim.MessageID).Scan(&status, &inFlight, &dispatchTokenIsNull, &count, &lastErrorCode); err != nil {
		t.Fatal(err)
	}
	if status != "RETRY_PENDING" || inFlight || !dispatchTokenIsNull || count != 1 || lastErrorCode != postgres.PricingTransientTransport {
		t.Fatalf("retry state not committed atomically: status=%s in_flight=%v token_null=%v count=%d last_error=%s", status, inFlight, dispatchTokenIsNull, count, lastErrorCode)
	}
}

func newPricingClaim(t *testing.T, sku string) (*pgxpool.Pool, *postgres.Inbox, *postgres.PricingAttempts, postgres.InboxClaim) {
	t.Helper()
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	request := domain.CreateOrder{Currency: "INR", Items: []domain.CreateOrderItem{{SKU: sku, Quantity: 2}}}
	hash, err := postgres.RequestHash(request)
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := store.AcceptOrder(ctx, "pricing-attempt-test-"+sku, request, hash)
	if err != nil {
		t.Fatal(err)
	}
	var raw string
	if err := pool.QueryRow(ctx, `SELECT payload::text FROM outbox_events WHERE aggregate_id=$1 AND event_type='order.created'`, accepted.OrderID).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	event, err := eventcontract.Unmarshal([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	inbox := postgres.NewInbox(pool, 3*time.Second)
	if _, err := inbox.Receive(ctx, "pricing-worker-test", []byte(raw)); err != nil {
		t.Fatal(err)
	}
	claims, err := inbox.Claim(ctx, "pricing-worker-test", 1, time.Minute)
	if err != nil || len(claims) != 1 {
		t.Fatalf("initial claim=%#v err=%v", claims, err)
	}
	if claims[0].Event.ID != event.ID {
		t.Fatalf("claimed event ID=%s, expected %s", claims[0].Event.ID, event.ID)
	}
	return pool, inbox, postgres.NewPricingAttempts(pool, 3*time.Second), claims[0]
}

func testPricingResponse(request pricingcontract.QuoteRequest) pricingcontract.QuoteResponse {
	digest := sha256.Sum256([]byte("orderflow-quote-v1:" + strings.ToLower(request.PricingAttemptID)))
	return pricingcontract.QuoteResponse{
		QuoteID: "quote-" + hex.EncodeToString(digest[:]), OrderID: request.OrderID, PricingAttemptID: request.PricingAttemptID,
		Currency: "INR", CatalogVersion: "test-catalog-v1",
		Items:      []pricingcontract.QuoteResponseItem{{LineNumber: 1, SKU: request.Items[0].SKU, Quantity: request.Items[0].Quantity, UnitPricePaise: 1250, LineTotalPaise: 2500}},
		TotalPaise: 2500,
	}
}
