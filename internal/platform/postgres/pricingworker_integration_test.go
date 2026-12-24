package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/eventcontract"
	"github.com/pragathijp/orderflow/internal/platform/config"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
	"github.com/pragathijp/orderflow/internal/pricingclient"
	"github.com/pragathijp/orderflow/internal/pricingcontract"
	"github.com/pragathijp/orderflow/internal/pricingworker"
)

func TestPostgresPricingWorkerStagesSuccessfulQuote(t *testing.T) {
	pool, inbox, attempts, claim := newPricingClaim(t, "SKU-WORKER-SUCCESS")
	idempotencyHeader := make(chan string, 1)
	server, calls := pricingWorkerServer(t, func(w http.ResponseWriter, r *http.Request, _ int32) {
		idempotencyHeader <- r.Header.Get("Idempotency-Key")
		var request pricingcontract.QuoteRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(testPricingResponse(request))
	})
	defer server.Close()
	worker := newPricingWorkerForTest(t, inbox, attempts, server.URL, 3)
	if err := worker.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	var attempt postgres.PricingAttempt
	var attemptStatus string
	var dispatchInFlight bool
	if err := pool.QueryRow(context.Background(), `SELECT id::text,idempotency_key,request_attempt_count,status,dispatch_in_flight FROM pricing_attempts WHERE order_id=$1 AND source_message_id=$2`, claim.Event.Aggregate.ID, claim.MessageID).Scan(&attempt.ID, &attempt.IdempotencyKey, &attempt.RequestAttemptCount, &attemptStatus, &dispatchInFlight); err != nil {
		t.Fatal(err)
	}
	var observedKey string
	select {
	case observedKey = <-idempotencyHeader:
	case <-time.After(3 * time.Second):
		t.Fatal("pricing API did not report the idempotency key")
	}
	if calls.Load() != 1 || observedKey != attempt.IdempotencyKey || attemptStatus != "SUCCEEDED" || attempt.RequestAttemptCount != 1 || dispatchInFlight {
		t.Fatalf("unexpected durable worker result: calls=%d key_match=%v attempt=%#v status=%s inflight=%v", calls.Load(), observedKey == attempt.IdempotencyKey, attempt, attemptStatus, dispatchInFlight)
	}
	var status string
	var inboxClaims int
	if err := pool.QueryRow(context.Background(), `SELECT status,attempt_count FROM processed_messages WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID).Scan(&status, &inboxClaims); err != nil {
		t.Fatal(err)
	}
	if status != "COMPLETED" || inboxClaims != 1 {
		t.Fatalf("worker did not atomically complete inbox or confused counters: status=%s inbox_claims=%d", status, inboxClaims)
	}
	assertPricingOrderState(t, pool, claim.Event.Aggregate.ID, "PRICED", 3)
	var resultCount, eventCount int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM pricing_results WHERE order_id=$1`, claim.Event.Aggregate.ID).Scan(&resultCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_type='pricing.completed'`, claim.Event.Aggregate.ID).Scan(&eventCount); err != nil {
		t.Fatal(err)
	}
	if resultCount != 1 || eventCount != 1 {
		t.Fatalf("success finalization rows: pricing_results=%d pricing.completed=%d", resultCount, eventCount)
	}
}

func TestPostgresPricingWorkerFinalizesPermanentFailure(t *testing.T) {
	pool, inbox, _, claim := newPricingClaim(t, "SKU-WORKER-PERMANENT-FAILURE")
	server, calls := pricingWorkerServer(t, func(w http.ResponseWriter, _ *http.Request, _ int32) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte(`{"error":{"code":"unknown_sku","message":"private provider detail","retryable":false}}`))
	})
	defer server.Close()
	worker := newPricingWorkerForTest(t, inbox, postgres.NewPricingAttempts(pool, 3*time.Second), server.URL, 3)
	if err := worker.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	var orderState, failureCode, attemptState, inboxState string
	var orderVersion, dispatchCount int
	if err := pool.QueryRow(context.Background(), `SELECT o.state,o.aggregate_version,o.failure_code,a.status,a.request_attempt_count,p.status FROM orders o JOIN pricing_attempts a ON a.order_id=o.id JOIN processed_messages p ON p.message_id=a.source_message_id WHERE o.id=$1 AND p.consumer_name=$2`, claim.Event.Aggregate.ID, claim.ConsumerName).Scan(&orderState, &orderVersion, &failureCode, &attemptState, &dispatchCount, &inboxState); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || orderState != "FAILED" || orderVersion != 3 || failureCode != postgres.PricingFailureUnknownSKU || attemptState != "FAILED" || dispatchCount != 1 || inboxState != "FAILED" {
		t.Fatalf("permanent failure was not atomically finalized: calls=%d order=%s/%d code=%s attempt=%s dispatches=%d inbox=%s", calls.Load(), orderState, orderVersion, failureCode, attemptState, dispatchCount, inboxState)
	}
	assertPricingFailedEvent(t, pool, claim, claim.Event.Aggregate.ID, postgres.PricingFailureUnknownSKU, 1)
	var payload string
	if err := pool.QueryRow(context.Background(), `SELECT payload::text FROM outbox_events WHERE aggregate_id=$1 AND event_type='pricing.failed'`, claim.Event.Aggregate.ID).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(payload, "private provider detail") {
		t.Fatal("raw API failure details leaked into pricing.failed payload")
	}
}

func TestPostgresPricingWorkerRecoveryReusesAttemptAndSeparatesCounters(t *testing.T) {
	pool, inbox, attempts, firstClaim := newPricingClaim(t, "SKU-WORKER-RECOVERY")
	type requestIdentity struct {
		idempotencyKey string
		attemptID      string
	}
	requestIdentities := make(chan requestIdentity, 2)
	server, calls := pricingWorkerServer(t, func(w http.ResponseWriter, r *http.Request, call int32) {
		var request pricingcontract.QuoteRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		requestIdentities <- requestIdentity{
			idempotencyKey: r.Header.Get("Idempotency-Key"),
			attemptID:      request.PricingAttemptID,
		}
		if call == 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"code":"temporarily_unavailable","message":"retry","retryable":true}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(testPricingResponse(request))
	})
	defer server.Close()
	worker := newPricingWorkerForTest(t, inbox, attempts, server.URL, 3)
	if err := worker.ProcessClaim(context.Background(), firstClaim); err != nil {
		t.Fatal(err)
	}
	var firstAttempt postgres.PricingAttempt
	if err := pool.QueryRow(context.Background(), `SELECT id::text,order_id::text,idempotency_key,request_attempt_count,status,dispatch_in_flight FROM pricing_attempts WHERE order_id=$1 AND source_message_id=$2`, firstClaim.Event.Aggregate.ID, firstClaim.MessageID).Scan(&firstAttempt.ID, &firstAttempt.OrderID, &firstAttempt.IdempotencyKey, &firstAttempt.RequestAttemptCount, &firstAttempt.Status, &firstAttempt.DispatchInFlight); err != nil {
		t.Fatal(err)
	}
	var inboxStatus string
	var firstInboxClaims int
	if err := pool.QueryRow(context.Background(), `SELECT status,attempt_count FROM processed_messages WHERE consumer_name=$1 AND message_id=$2`, firstClaim.ConsumerName, firstClaim.MessageID).Scan(&inboxStatus, &firstInboxClaims); err != nil {
		t.Fatal(err)
	}
	if inboxStatus != "RETRY_PENDING" || firstInboxClaims != 1 || firstAttempt.RequestAttemptCount != 1 || firstAttempt.DispatchInFlight {
		t.Fatalf("first transient dispatch state: inbox=%s claims=%d attempt=%#v", inboxStatus, firstInboxClaims, firstAttempt)
	}
	if _, err := pool.Exec(context.Background(), `UPDATE processed_messages SET next_attempt_at=now()-interval '1 second' WHERE consumer_name=$1 AND message_id=$2`, firstClaim.ConsumerName, firstClaim.MessageID); err != nil {
		t.Fatal(err)
	}
	secondClaims, err := inbox.Claim(context.Background(), firstClaim.ConsumerName, 1, time.Minute)
	if err != nil || len(secondClaims) != 1 {
		t.Fatalf("reclaim retry-pending event: claims=%d err=%v", len(secondClaims), err)
	}
	if err := worker.ProcessClaim(context.Background(), secondClaims[0]); err != nil {
		t.Fatal(err)
	}
	var secondAttempt postgres.PricingAttempt
	var secondDispatchInFlight bool
	if err := pool.QueryRow(context.Background(), `SELECT id::text,order_id::text,idempotency_key,request_attempt_count,status,dispatch_in_flight FROM pricing_attempts WHERE order_id=$1 AND source_message_id=$2`, firstClaim.Event.Aggregate.ID, firstClaim.MessageID).Scan(&secondAttempt.ID, &secondAttempt.OrderID, &secondAttempt.IdempotencyKey, &secondAttempt.RequestAttemptCount, &secondAttempt.Status, &secondDispatchInFlight); err != nil {
		t.Fatal(err)
	}
	var secondInboxStatus string
	var secondInboxClaims int
	if err := pool.QueryRow(context.Background(), `SELECT status,attempt_count FROM processed_messages WHERE consumer_name=$1 AND message_id=$2`, firstClaim.ConsumerName, firstClaim.MessageID).Scan(&secondInboxStatus, &secondInboxClaims); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatalf("pricing API received %d requests, want two", calls.Load())
	}
	observed := make([]requestIdentity, 0, 2)
	for range 2 {
		select {
		case identity := <-requestIdentities:
			observed = append(observed, identity)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for both pricing request identities")
		}
	}
	for i, identity := range observed {
		if identity.idempotencyKey != firstAttempt.IdempotencyKey || identity.attemptID != firstAttempt.ID {
			t.Fatalf("request %d changed logical pricing identity: got key=%q attempt=%q, want key=%q attempt=%q", i+1, identity.idempotencyKey, identity.attemptID, firstAttempt.IdempotencyKey, firstAttempt.ID)
		}
	}
	if observed[0] != observed[1] {
		t.Fatalf("recovery changed request identity: first=%#v second=%#v", observed[0], observed[1])
	}
	if secondClaims[0].Attempt != 2 || secondInboxClaims != 2 || secondAttempt.RequestAttemptCount != 2 || firstAttempt.ID != secondAttempt.ID || firstAttempt.IdempotencyKey != secondAttempt.IdempotencyKey || calls.Load() != 2 || secondAttempt.Status != "SUCCEEDED" || secondDispatchInFlight {
		t.Fatalf("recovery changed identity or conflated counters: first=%#v second=%#v inbox_claims=%d calls=%d", firstAttempt, secondAttempt, secondInboxClaims, calls.Load())
	}
	var orderStatus string
	var orderVersion int64
	if err := pool.QueryRow(context.Background(), `SELECT state,aggregate_version FROM orders WHERE id=$1`, firstAttempt.OrderID).Scan(&orderStatus, &orderVersion); err != nil {
		t.Fatal(err)
	}
	if secondInboxStatus != "COMPLETED" || orderStatus != "PRICED" || orderVersion != 3 {
		t.Fatalf("successful retry was not finalized: inbox=%s order=%s/%d", secondInboxStatus, orderStatus, orderVersion)
	}
	var resultCount, completedEventCount int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM pricing_results WHERE order_id=$1`, firstAttempt.OrderID).Scan(&resultCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_type='pricing.completed'`, firstAttempt.OrderID).Scan(&completedEventCount); err != nil {
		t.Fatal(err)
	}
	if resultCount != 1 || completedEventCount != 1 {
		t.Fatalf("recovered success result/event count: results=%d events=%d", resultCount, completedEventCount)
	}
}

func TestPostgresPricingWorkerRejectsStaleClaim(t *testing.T) {
	pool, inbox, attempts, staleClaim := newPricingClaim(t, "SKU-WORKER-STALE")
	attempt, err := attempts.Ensure(context.Background(), staleClaim)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := attempts.AuthorizeDispatch(context.Background(), staleClaim, attempt.ID, 3); err != nil {
		t.Fatal(err)
	}
	server, calls := pricingWorkerServer(t, func(w http.ResponseWriter, r *http.Request, _ int32) {
		var request pricingcontract.QuoteRequest
		_ = json.NewDecoder(r.Body).Decode(&request)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(testPricingResponse(request))
	})
	defer server.Close()
	worker := newPricingWorkerForTest(t, inbox, attempts, server.URL, 3)
	// Invalidate and reclaim the lease before invoking the stale worker.
	if _, err := pool.Exec(context.Background(), `UPDATE processed_messages SET lease_expires_at=now()-interval '1 second' WHERE consumer_name=$1 AND message_id=$2`, staleClaim.ConsumerName, staleClaim.MessageID); err != nil {
		t.Fatal(err)
	}
	newClaim, err := inbox.Claim(context.Background(), staleClaim.ConsumerName, 1, time.Minute)
	if err != nil || len(newClaim) != 1 {
		t.Fatalf("reclaim stale event: claims=%d err=%v", len(newClaim), err)
	}
	if err := worker.ProcessClaim(context.Background(), staleClaim); !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("stale worker process error=%v, want ErrClaimLost", err)
	}
	if _, err := attempts.AuthorizeDispatch(context.Background(), staleClaim, attempt.ID, 3); !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("stale dispatch authorization error=%v, want ErrClaimLost", err)
	}
	if err := attempts.StageResponse(context.Background(), staleClaim, attempt.ID, testPricingResponse(attempt.Request)); !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("stale response staging error=%v, want ErrClaimLost", err)
	}
	loaded, err := attempts.Load(context.Background(), newClaim[0], attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 0 || loaded.Status != "PENDING" || !loaded.DispatchInFlight || loaded.RequestAttemptCount != 1 {
		t.Fatalf("stale worker changed durable state or called API: calls=%d attempt=%#v", calls.Load(), loaded)
	}
}

func TestPostgresPricingWorkerLeaseLossPreventsResponseStaging(t *testing.T) {
	pool, inbox, attempts, claim := newPricingClaim(t, "SKU-WORKER-LEASE-LOSS")
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseRequest := func() { releaseOnce.Do(func() { close(release) }) }
	server, calls := pricingWorkerServer(t, func(w http.ResponseWriter, r *http.Request, _ int32) {
		var request pricingcontract.QuoteRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		started <- struct{}{}
		<-release
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(testPricingResponse(request))
	})
	defer releaseRequest()
	worker := newPricingWorkerForTest(t, inbox, attempts, server.URL, 3)
	result := make(chan error, 1)
	go func() { result <- worker.ProcessClaim(context.Background(), claim) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("pricing request did not start")
	}
	if _, err := pool.Exec(context.Background(), `UPDATE processed_messages SET lease_expires_at=now()-interval '1 second' WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := inbox.Claim(context.Background(), claim.ConsumerName, 1, time.Minute)
	if err != nil || len(reclaimed) != 1 {
		t.Fatalf("reclaim lease while request is active: claims=%d err=%v", len(reclaimed), err)
	}
	releaseRequest()
	if err := <-result; !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("old worker completion error=%v, want ErrClaimLost", err)
	}
	var attemptID string
	if err := pool.QueryRow(context.Background(), `SELECT id::text FROM pricing_attempts WHERE order_id=$1`, claim.Event.Aggregate.ID).Scan(&attemptID); err != nil {
		t.Fatal(err)
	}
	loaded, err := attempts.Load(context.Background(), reclaimed[0], attemptID)
	if err != nil {
		t.Fatal(err)
	}
	var status string
	var inFlight bool
	var count int
	if err := pool.QueryRow(context.Background(), `SELECT status,dispatch_in_flight,request_attempt_count FROM pricing_attempts WHERE order_id=$1`, claim.Event.Aggregate.ID).Scan(&status, &inFlight, &count); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || status != "PENDING" || loaded.Status != "PENDING" || !inFlight || count != 1 {
		t.Fatalf("stale response changed durable attempt: calls=%d status=%s loaded=%s in_flight=%v count=%d", calls.Load(), status, loaded.Status, inFlight, count)
	}
}

func TestPostgresPricingWorkerFinalTimeoutExhaustsAfterRecovery(t *testing.T) {
	pool, inbox, attempts, firstClaim := newPricingClaim(t, "SKU-WORKER-FINAL-TIMEOUT")
	server, calls := pricingWorkerServer(t, func(w http.ResponseWriter, _ *http.Request, _ int32) {
		time.Sleep(250 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	})
	defer server.Close()
	worker := newPricingWorkerWithTimeout(t, inbox, attempts, server.URL, 1, 100*time.Millisecond)
	if _, err := pool.Exec(context.Background(), `CREATE FUNCTION reject_failure_ready() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN IF NEW.status = 'FAILURE_READY' THEN RAISE EXCEPTION 'simulate crash before exhaustion commit'; END IF; RETURN NEW; END $$`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `CREATE TRIGGER reject_failure_ready BEFORE UPDATE ON pricing_attempts FOR EACH ROW EXECUTE FUNCTION reject_failure_ready()`); err != nil {
		t.Fatal(err)
	}
	if err := worker.ProcessClaim(context.Background(), firstClaim); err == nil {
		t.Fatal("expected simulated exhaustion transaction failure")
	}
	var inboxStatus, attemptStatus string
	var inFlight bool
	var count int
	if err := pool.QueryRow(context.Background(), `SELECT p.status,a.status,a.dispatch_in_flight,a.request_attempt_count FROM processed_messages p JOIN pricing_attempts a ON a.source_message_id=p.message_id WHERE p.consumer_name=$1 AND p.message_id=$2`, firstClaim.ConsumerName, firstClaim.MessageID).Scan(&inboxStatus, &attemptStatus, &inFlight, &count); err != nil {
		t.Fatal(err)
	}
	if inboxStatus != "PROCESSING" || attemptStatus != "PENDING" || !inFlight || count != 1 {
		t.Fatalf("ambiguous final dispatch was not retained for recovery: inbox=%s attempt=%s inflight=%v count=%d", inboxStatus, attemptStatus, inFlight, count)
	}
	if _, err := pool.Exec(context.Background(), `DROP TRIGGER reject_failure_ready ON pricing_attempts; DROP FUNCTION reject_failure_ready()`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `UPDATE processed_messages SET lease_expires_at=now()-interval '1 second' WHERE consumer_name=$1 AND message_id=$2`, firstClaim.ConsumerName, firstClaim.MessageID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := inbox.Claim(context.Background(), firstClaim.ConsumerName, 1, time.Minute)
	if err != nil || len(reclaimed) != 1 {
		t.Fatalf("reclaim final timeout: claims=%d err=%v", len(reclaimed), err)
	}
	if err := worker.ProcessClaim(context.Background(), reclaimed[0]); err != nil {
		t.Fatal(err)
	}
	var orderState, inboxState, attemptState, failureCode string
	var orderVersion int64
	var dispatchCount int
	if err := pool.QueryRow(context.Background(), `SELECT o.state,o.aggregate_version,p.status,a.status,a.terminal_failure_code,a.request_attempt_count FROM orders o JOIN pricing_attempts a ON a.order_id=o.id JOIN processed_messages p ON p.message_id=a.source_message_id WHERE o.id=$1 AND p.consumer_name=$2`, firstClaim.Event.Aggregate.ID, firstClaim.ConsumerName).Scan(&orderState, &orderVersion, &inboxState, &attemptState, &failureCode, &dispatchCount); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || orderState != "FAILED" || orderVersion != 3 || inboxState != "FAILED" || attemptState != "FAILED" || failureCode != postgres.PricingFailureRetriesExhausted || dispatchCount != 1 {
		t.Fatalf("final dispatch was retried or not finalized: calls=%d order=%s/%d inbox=%s attempt=%s code=%s dispatches=%d", calls.Load(), orderState, orderVersion, inboxState, attemptState, failureCode, dispatchCount)
	}
	assertPricingFailedEvent(t, pool, reclaimed[0], firstClaim.Event.Aggregate.ID, postgres.PricingFailureRetriesExhausted, 1)
}

func TestPostgresPricingWorkerTransientRetryIsAtomic(t *testing.T) {
	pool, inbox, attempts, claim := newPricingClaim(t, "SKU-WORKER-RETRY-ATOMIC")
	server, calls := pricingWorkerServer(t, func(w http.ResponseWriter, _ *http.Request, _ int32) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"code":"temporarily_unavailable","message":"retry","retryable":true}}`))
	})
	defer server.Close()
	worker := newPricingWorkerForTest(t, inbox, attempts, server.URL, 3)
	if _, err := pool.Exec(context.Background(), `CREATE FUNCTION reject_retry_pending() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN IF NEW.status = 'RETRY_PENDING' THEN RAISE EXCEPTION 'simulate inbox retry write failure'; END IF; RETURN NEW; END $$`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `CREATE TRIGGER reject_retry_pending BEFORE UPDATE ON processed_messages FOR EACH ROW EXECUTE FUNCTION reject_retry_pending()`); err != nil {
		t.Fatal(err)
	}
	if err := worker.ProcessClaim(context.Background(), claim); err == nil {
		t.Fatal("expected atomic retry transaction failure")
	}
	if calls.Load() != 1 {
		t.Fatalf("pricing API received %d requests, want one retryable response before rollback check", calls.Load())
	}
	var inboxStatus, attemptStatus, lastError string
	var inboxToken string
	var dispatchToken string
	var inFlight bool
	var count int
	if err := pool.QueryRow(context.Background(), `SELECT p.status,p.claim_token::text,a.status,a.dispatch_in_flight,a.dispatch_claim_token::text,a.request_attempt_count,COALESCE(a.last_error_code,'') FROM processed_messages p JOIN pricing_attempts a ON a.source_message_id=p.message_id WHERE p.consumer_name=$1 AND p.message_id=$2`, claim.ConsumerName, claim.MessageID).Scan(&inboxStatus, &inboxToken, &attemptStatus, &inFlight, &dispatchToken, &count, &lastError); err != nil {
		t.Fatal(err)
	}
	if inboxStatus != "PROCESSING" || inboxToken != claim.ClaimToken || attemptStatus != "PENDING" || !inFlight || dispatchToken != claim.ClaimToken || count != 1 || lastError != "" {
		t.Fatalf("transient bookkeeping was partially committed: inbox=%s token=%s attempt=%s inflight=%v dispatch_token=%s count=%d last_error=%s", inboxStatus, inboxToken, attemptStatus, inFlight, dispatchToken, count, lastError)
	}
}

func TestPostgresPricingWorkerReadyOutcomesNeverCallAPI(t *testing.T) {
	for _, outcome := range []string{"RESPONSE_READY", "FAILURE_READY"} {
		t.Run(outcome, func(t *testing.T) {
			pool, inbox, attempts, claim := newPricingClaim(t, "SKU-WORKER-READY-"+outcome)
			attempt, err := attempts.Ensure(context.Background(), claim)
			if err != nil {
				t.Fatal(err)
			}
			expectedDispatchCount := 0
			if outcome == "RESPONSE_READY" {
				if _, err := attempts.AuthorizeDispatch(context.Background(), claim, attempt.ID, 3); err != nil {
					t.Fatal(err)
				}
				expectedDispatchCount = 1
				if err := attempts.StageResponse(context.Background(), claim, attempt.ID, testPricingResponse(attempt.Request)); err != nil {
					t.Fatal(err)
				}
			} else if err := attempts.StageFailure(context.Background(), claim, attempt.ID, postgres.PricingFailurePermanentAPI, 3); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(context.Background(), `UPDATE processed_messages SET lease_expires_at=now()-interval '1 second' WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID); err != nil {
				t.Fatal(err)
			}
			reclaimed, err := inbox.Claim(context.Background(), claim.ConsumerName, 1, time.Minute)
			if err != nil || len(reclaimed) != 1 {
				t.Fatalf("reclaim ready outcome: claims=%d err=%v", len(reclaimed), err)
			}
			server, calls := pricingWorkerServer(t, func(w http.ResponseWriter, _ *http.Request, _ int32) {
				http.Error(w, "must not be called", http.StatusInternalServerError)
			})
			defer server.Close()
			worker := newPricingWorkerForTest(t, inbox, attempts, server.URL, 3)
			if err := worker.ProcessClaim(context.Background(), reclaimed[0]); err != nil {
				t.Fatal(err)
			}
			var attemptStatus, orderState, inboxStatus string
			var orderVersion, dispatchCount int
			if err := pool.QueryRow(context.Background(), `SELECT a.status,o.state,o.aggregate_version,p.status,a.request_attempt_count FROM pricing_attempts a JOIN orders o ON o.id=a.order_id JOIN processed_messages p ON p.message_id=a.source_message_id WHERE a.id=$1 AND p.consumer_name=$2`, attempt.ID, claim.ConsumerName).Scan(&attemptStatus, &orderState, &orderVersion, &inboxStatus, &dispatchCount); err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 0 || dispatchCount != expectedDispatchCount || inboxStatus == "PROCESSING" {
				t.Fatalf("ready outcome was redispatched or left recoverable: calls=%d dispatches=%d inbox=%s", calls.Load(), dispatchCount, inboxStatus)
			}
			if outcome == "RESPONSE_READY" && (attemptStatus != "SUCCEEDED" || orderState != "PRICED" || orderVersion != 3 || inboxStatus != "COMPLETED") {
				t.Fatalf("recovered response was not finalized: attempt=%s order=%s/%d inbox=%s", attemptStatus, orderState, orderVersion, inboxStatus)
			}
			if outcome == "FAILURE_READY" && (attemptStatus != "FAILED" || orderState != "FAILED" || orderVersion != 3 || inboxStatus != "FAILED") {
				t.Fatalf("recovered failure was not finalized: attempt=%s order=%s/%d inbox=%s", attemptStatus, orderState, orderVersion, inboxStatus)
			}
		})
	}
}

func TestPostgresPricingWorkerFinalizationFailureRecoversWithoutRedispatch(t *testing.T) {
	pool, inbox, attempts, firstClaim := newPricingClaim(t, "SKU-WORKER-FINALIZE-RECOVERY")
	server, calls := pricingWorkerServer(t, func(w http.ResponseWriter, r *http.Request, _ int32) {
		var request pricingcontract.QuoteRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(testPricingResponse(request))
	})
	defer server.Close()
	worker := newPricingWorkerForTest(t, inbox, attempts, server.URL, 3)
	if _, err := pool.Exec(context.Background(), `CREATE FUNCTION reject_worker_completed_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN IF NEW.event_type='pricing.completed' THEN RAISE EXCEPTION 'simulate finalization failure'; END IF; RETURN NEW; END $$`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `CREATE TRIGGER reject_worker_completed_outbox BEFORE INSERT ON outbox_events FOR EACH ROW EXECUTE FUNCTION reject_worker_completed_outbox()`); err != nil {
		t.Fatal(err)
	}
	if err := worker.ProcessClaim(context.Background(), firstClaim); err == nil {
		t.Fatal("expected injected pricing.completed outbox failure")
	}
	var orderState, attemptState, inboxState string
	var orderVersion, resultCount, lineCount, completedEvents, dispatchCount int
	if err := pool.QueryRow(context.Background(), `SELECT o.state,o.aggregate_version,a.status,a.request_attempt_count,p.status,
		(SELECT count(*) FROM pricing_results r WHERE r.order_id=o.id),
		(SELECT count(*) FROM pricing_result_lines l WHERE l.order_id=o.id),
		(SELECT count(*) FROM outbox_events e WHERE e.aggregate_id=o.id AND e.event_type='pricing.completed')
		FROM orders o JOIN pricing_attempts a ON a.order_id=o.id JOIN processed_messages p ON p.message_id=a.source_message_id
		WHERE o.id=$1 AND p.consumer_name=$2`, firstClaim.Event.Aggregate.ID, firstClaim.ConsumerName).Scan(&orderState, &orderVersion, &attemptState, &dispatchCount, &inboxState, &resultCount, &lineCount, &completedEvents); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || orderState != "PRICING" || orderVersion != 2 || attemptState != "RESPONSE_READY" || dispatchCount != 1 || inboxState != "PROCESSING" || resultCount != 0 || lineCount != 0 || completedEvents != 0 {
		t.Fatalf("failed finalization did not preserve ready work atomically: calls=%d order=%s/%d attempt=%s dispatches=%d inbox=%s results=%d lines=%d events=%d", calls.Load(), orderState, orderVersion, attemptState, dispatchCount, inboxState, resultCount, lineCount, completedEvents)
	}
	if _, err := pool.Exec(context.Background(), `DROP TRIGGER reject_worker_completed_outbox ON outbox_events; DROP FUNCTION reject_worker_completed_outbox()`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `UPDATE processed_messages SET lease_expires_at=now()-interval '1 second' WHERE consumer_name=$1 AND message_id=$2`, firstClaim.ConsumerName, firstClaim.MessageID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := inbox.Claim(context.Background(), firstClaim.ConsumerName, 1, time.Minute)
	if err != nil || len(reclaimed) != 1 {
		t.Fatalf("reclaim staged response: claims=%d err=%v", len(reclaimed), err)
	}
	if err := worker.ProcessClaim(context.Background(), reclaimed[0]); err != nil {
		t.Fatal(err)
	}
	var finalAttemptState, finalInboxState, finalOrderState string
	var finalVersion int64
	if err := pool.QueryRow(context.Background(), `SELECT o.state,o.aggregate_version,a.status,p.status FROM orders o JOIN pricing_attempts a ON a.order_id=o.id JOIN processed_messages p ON p.message_id=a.source_message_id WHERE o.id=$1 AND p.consumer_name=$2`, firstClaim.Event.Aggregate.ID, firstClaim.ConsumerName).Scan(&finalOrderState, &finalVersion, &finalAttemptState, &finalInboxState); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || finalOrderState != "PRICED" || finalVersion != 3 || finalAttemptState != "SUCCEEDED" || finalInboxState != "COMPLETED" {
		t.Fatalf("recovered response was not finalized without redispatch: calls=%d order=%s/%d attempt=%s inbox=%s", calls.Load(), finalOrderState, finalVersion, finalAttemptState, finalInboxState)
	}
	var finalResultCount, finalCompletedEvents int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM pricing_results WHERE order_id=$1`, firstClaim.Event.Aggregate.ID).Scan(&finalResultCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_type='pricing.completed'`, firstClaim.Event.Aggregate.ID).Scan(&finalCompletedEvents); err != nil {
		t.Fatal(err)
	}
	if finalResultCount != 1 || finalCompletedEvents != 1 {
		t.Fatalf("recovered finalization rows: results=%d pricing.completed=%d", finalResultCount, finalCompletedEvents)
	}
}

func TestPostgresPricingWorkerScannerRecoversInboxStates(t *testing.T) {
	for _, initial := range []string{"RECEIVED", "RETRY_PENDING", "expired PROCESSING"} {
		t.Run(initial, func(t *testing.T) {
			pool, inbox, attempts, claim := newPricingClaim(t, "SKU-WORKER-SCANNER-"+initial)
			switch initial {
			case "RECEIVED":
				if _, err := pool.Exec(context.Background(), `UPDATE processed_messages SET status='RECEIVED',claim_token=NULL,lease_expires_at=NULL,attempt_count=0,completed_at=NULL WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID); err != nil {
					t.Fatal(err)
				}
			case "RETRY_PENDING":
				if err := inbox.Retry(context.Background(), claim, 0, errors.New("test retry")); err != nil {
					t.Fatal(err)
				}
			case "expired PROCESSING":
				if _, err := pool.Exec(context.Background(), `UPDATE processed_messages SET lease_expires_at=now()-interval '1 second' WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID); err != nil {
					t.Fatal(err)
				}
			}
			server, calls := pricingWorkerServer(t, func(w http.ResponseWriter, r *http.Request, _ int32) {
				var request pricingcontract.QuoteRequest
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					http.Error(w, "bad request", http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(testPricingResponse(request))
			})
			defer server.Close()
			worker := newPricingWorkerForTest(t, inbox, attempts, server.URL, 3)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			runDone := make(chan error, 1)
			go func() { runDone <- worker.Run(ctx) }()
			waitForPricingFinalization(t, pool, claim.Event.ID, "SUCCEEDED", "PRICED", "COMPLETED")
			cancel()
			select {
			case err := <-runDone:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("scanner did not stop after cancellation")
			}
			if calls.Load() != 1 {
				t.Fatalf("scanner made %d requests, want exactly one", calls.Load())
			}
		})
	}
}

func TestPostgresPricingWorkerUnsupportedCurrencyIsDisposedWithoutAPI(t *testing.T) {
	pool, _ := testPostgresStore(t)
	orderID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	eventID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	correlationID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	event := domain.EventEnvelope{
		ID: eventID, Type: "order.created", SchemaVersion: 1, OccurredAt: time.Now().UTC(), CorrelationID: correlationID,
		Aggregate: domain.EventAggregate{Type: "order", ID: orderID, Version: 1},
		Data:      json.RawMessage(`{"order_id":"` + orderID + `","currency":"USD","items":[{"sku":"SKU-USD-WORKER","quantity":1}]}`),
	}
	raw, err := eventcontract.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	inbox := postgres.NewInbox(pool, 3*time.Second)
	if _, err := inbox.Receive(context.Background(), "pricing-worker-test", raw); err != nil {
		t.Fatal(err)
	}
	claims, err := inbox.Claim(context.Background(), "pricing-worker-test", 1, time.Minute)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claim non-INR event: claims=%d err=%v", len(claims), err)
	}
	attempts := postgres.NewPricingAttempts(pool, 3*time.Second)
	server, calls := pricingWorkerServer(t, func(w http.ResponseWriter, _ *http.Request, _ int32) {
		http.Error(w, "must not be called", http.StatusInternalServerError)
	})
	defer server.Close()
	worker := newPricingWorkerForTest(t, inbox, attempts, server.URL, 3)
	if err := worker.ProcessClaim(context.Background(), claims[0]); err != nil {
		t.Fatal(err)
	}
	var dispositionReason, observedCurrency, inboxStatus string
	if err := pool.QueryRow(context.Background(), `SELECT d.reason,d.observed_currency,p.status FROM consumer_dispositions d JOIN processed_messages p USING(consumer_name,message_id) WHERE d.consumer_name=$1 AND d.message_id=$2`, claims[0].ConsumerName, claims[0].MessageID).Scan(&dispositionReason, &observedCurrency, &inboxStatus); err != nil {
		t.Fatal(err)
	}
	var attemptCount int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM pricing_attempts WHERE order_id=$1`, orderID).Scan(&attemptCount); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 0 || dispositionReason != postgres.DispositionUnsupportedCurrency || observedCurrency != "USD" || inboxStatus != "QUARANTINED" || attemptCount != 0 {
		t.Fatalf("unsupported currency was not safely disposed: calls=%d disposition=%s currency=%s inbox=%s attempts=%d", calls.Load(), dispositionReason, observedCurrency, inboxStatus, attemptCount)
	}
}

func TestPostgresPricingWorkerShutdownPreservesUnresolvedDispatch(t *testing.T) {
	pool, inbox, attempts, claim := newPricingClaim(t, "SKU-WORKER-SHUTDOWN")
	if _, err := pool.Exec(context.Background(), `UPDATE processed_messages SET status='RECEIVED',claim_token=NULL,lease_expires_at=NULL,attempt_count=0 WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{}, 1)
	releaseServer := make(chan struct{})
	server, calls := pricingWorkerServer(t, func(_ http.ResponseWriter, r *http.Request, _ int32) {
		started <- struct{}{}
		select {
		case <-r.Context().Done():
		case <-releaseServer:
		}
	})
	t.Cleanup(func() { close(releaseServer) })
	worker := newPricingWorkerForTest(t, inbox, attempts, server.URL, 3)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- worker.Run(ctx) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not start API request")
	}
	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not stop after shutdown grace")
	}
	var inboxStatus, attemptStatus string
	var inFlight bool
	var count int
	if err := pool.QueryRow(context.Background(), `SELECT p.status,a.status,a.dispatch_in_flight,a.request_attempt_count FROM processed_messages p JOIN pricing_attempts a ON a.source_message_id=p.message_id WHERE p.consumer_name=$1 AND p.message_id=$2`, claim.ConsumerName, claim.MessageID).Scan(&inboxStatus, &attemptStatus, &inFlight, &count); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || inboxStatus != "PROCESSING" || attemptStatus != "PENDING" || !inFlight || count != 1 {
		t.Fatalf("shutdown falsely completed or cleared work: calls=%d inbox=%s attempt=%s inflight=%v count=%d", calls.Load(), inboxStatus, attemptStatus, inFlight, count)
	}
}

func TestPostgresPricingSuccessFinalizationIsAtomic(t *testing.T) {
	pool, inbox, attempts, claim := newPricingClaim(t, "SKU-FINALIZE-SUCCESS")
	attempt, response := stageReadyQuote(t, inbox, attempts, claim)
	if err := inbox.Complete(context.Background(), claim, func(ctx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return attempts.FinalizeSuccessTx(ctx, tx, claim, attempt.ID)
	}); err != nil {
		t.Fatal(err)
	}

	var resultID, quoteID, currency, catalogVersion string
	var totalPaise int64
	if err := pool.QueryRow(context.Background(), `SELECT id::text,quote_id,currency,catalog_version,total_paise FROM pricing_results WHERE order_id=$1`, attempt.OrderID).Scan(&resultID, &quoteID, &currency, &catalogVersion, &totalPaise); err != nil {
		t.Fatal(err)
	}
	if quoteID != response.QuoteID || currency != "INR" || catalogVersion != response.CatalogVersion || totalPaise != response.TotalPaise {
		t.Fatalf("persisted pricing result mismatch: id=%s quote=%s currency=%s catalog=%s total=%d response=%#v", resultID, quoteID, currency, catalogVersion, totalPaise, response)
	}
	var lineCount, lineNumber int
	var sku string
	var quantity, unitPrice, lineTotal int64
	if err := pool.QueryRow(context.Background(), `SELECT count(*),min(line_number),min(sku),min(quantity),min(unit_price_paise),min(line_total_paise) FROM pricing_result_lines WHERE pricing_result_id=$1`, resultID).Scan(&lineCount, &lineNumber, &sku, &quantity, &unitPrice, &lineTotal); err != nil {
		t.Fatal(err)
	}
	var sourceData domain.OrderCreatedData
	if err := json.Unmarshal(claim.Event.Data, &sourceData); err != nil {
		t.Fatal(err)
	}
	if lineCount != 1 || lineNumber != 1 || sku != sourceData.Items[0].SKU || quantity != 2 || unitPrice != 1250 || lineTotal != 2500 {
		t.Fatalf("pricing result line mismatch: count=%d line=%d sku=%s quantity=%d unit=%d total=%d", lineCount, lineNumber, sku, quantity, unitPrice, lineTotal)
	}

	assertPricingOrderState(t, pool, attempt.OrderID, "PRICED", 3)
	var attemptStatus, inboxStatus string
	var dispatchInFlight bool
	if err := pool.QueryRow(context.Background(), `SELECT a.status,a.dispatch_in_flight,p.status FROM pricing_attempts a JOIN processed_messages p ON p.message_id=a.source_message_id WHERE a.id=$1 AND p.consumer_name=$2`, attempt.ID, claim.ConsumerName).Scan(&attemptStatus, &dispatchInFlight, &inboxStatus); err != nil {
		t.Fatal(err)
	}
	if attemptStatus != "SUCCEEDED" || dispatchInFlight || inboxStatus != "COMPLETED" {
		t.Fatalf("success finalization state: attempt=%s in_flight=%v inbox=%s", attemptStatus, dispatchInFlight, inboxStatus)
	}
	var eventPayload string
	if err := pool.QueryRow(context.Background(), `SELECT payload::text FROM outbox_events WHERE aggregate_id=$1 AND event_type='pricing.completed'`, attempt.OrderID).Scan(&eventPayload); err != nil {
		t.Fatal(err)
	}
	event, err := eventcontract.Unmarshal([]byte(eventPayload))
	if err != nil {
		t.Fatal(err)
	}
	var eventData domain.PricingCompletedData
	if err := json.Unmarshal(event.Data, &eventData); err != nil {
		t.Fatal(err)
	}
	if event.Type != domain.EventPricingCompleted || event.SchemaVersion != 1 || event.Aggregate.Type != "order" || event.Aggregate.ID != attempt.OrderID || event.Aggregate.Version != 3 || event.CorrelationID != claim.Event.CorrelationID || event.CausationID == nil || *event.CausationID != claim.Event.ID || eventData.OrderID != attempt.OrderID || eventData.PricingResultID != resultID || eventData.Currency != "INR" || eventData.TotalPaise != response.TotalPaise {
		t.Fatalf("pricing.completed event mismatch: envelope=%#v data=%#v", event, eventData)
	}
	var resultCount, eventCount int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM pricing_results WHERE order_id=$1`, attempt.OrderID).Scan(&resultCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_type='pricing.completed'`, attempt.OrderID).Scan(&eventCount); err != nil {
		t.Fatal(err)
	}
	if resultCount != 1 || eventCount != 1 {
		t.Fatalf("success rows result=%d event=%d, want one each", resultCount, eventCount)
	}
	if err := inbox.Complete(context.Background(), claim, func(ctx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return attempts.FinalizeSuccessTx(ctx, tx, claim, attempt.ID)
	}); !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("duplicate finalization error=%v, want ErrClaimLost", err)
	}
}

func TestPostgresPricingFailureFinalizationPersistsStableOutcome(t *testing.T) {
	pool, inbox, attempts, claim := newPricingClaim(t, "SKU-FINALIZE-FAILURE")
	attempt, err := attempts.Ensure(context.Background(), claim)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := attempts.AuthorizeDispatch(context.Background(), claim, attempt.ID, 3); err != nil {
		t.Fatal(err)
	}
	if err := attempts.StageFailure(context.Background(), claim, attempt.ID, postgres.PricingFailureUnknownSKU, 3); err != nil {
		t.Fatal(err)
	}
	if err := inbox.Fail(context.Background(), claim, errors.New(postgres.PricingFailureUnknownSKU), func(ctx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return attempts.FinalizeFailureTx(ctx, tx, claim, attempt.ID)
	}); err != nil {
		t.Fatal(err)
	}
	assertPricingOrderState(t, pool, attempt.OrderID, "FAILED", 3)
	var failureCode, attemptStatus, inboxStatus string
	var dispatchCount int
	if err := pool.QueryRow(context.Background(), `SELECT o.failure_code,a.terminal_failure_code,a.status,a.request_attempt_count,p.status FROM orders o JOIN pricing_attempts a ON a.order_id=o.id JOIN processed_messages p ON p.message_id=a.source_message_id WHERE o.id=$1 AND p.consumer_name=$2`, attempt.OrderID, claim.ConsumerName).Scan(&failureCode, &attempt.TerminalFailureCode, &attemptStatus, &dispatchCount, &inboxStatus); err != nil {
		t.Fatal(err)
	}
	if failureCode != postgres.PricingFailureUnknownSKU || attempt.TerminalFailureCode != failureCode || attemptStatus != "FAILED" || dispatchCount != 1 || inboxStatus != "FAILED" {
		t.Fatalf("failure finalization state: order_code=%s attempt_code=%s attempt=%s dispatches=%d inbox=%s", failureCode, attempt.TerminalFailureCode, attemptStatus, dispatchCount, inboxStatus)
	}
	var pricingResultCount int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM pricing_results WHERE order_id=$1`, attempt.OrderID).Scan(&pricingResultCount); err != nil {
		t.Fatal(err)
	}
	if pricingResultCount != 0 {
		t.Fatalf("failed pricing created %d result rows", pricingResultCount)
	}
	assertPricingFailedEvent(t, pool, claim, attempt.OrderID, postgres.PricingFailureUnknownSKU, 1)
}

func TestPostgresPricingExhaustionFinalizationUsesPersistedDispatchCount(t *testing.T) {
	pool, inbox, attempts, firstClaim := newPricingClaim(t, "SKU-FINALIZE-EXHAUSTED")
	attempt, err := attempts.Ensure(context.Background(), firstClaim)
	if err != nil {
		t.Fatal(err)
	}
	if count, err := attempts.AuthorizeDispatch(context.Background(), firstClaim, attempt.ID, 2); err != nil || count != 1 {
		t.Fatalf("first authorization count=%d err=%v", count, err)
	}
	if err := inbox.RetryWith(context.Background(), firstClaim, 0, errors.New(postgres.PricingTransientTransport), func(ctx context.Context, tx pgx.Tx) error {
		return attempts.RecordTransientFailureTx(ctx, tx, firstClaim, attempt.ID, postgres.PricingTransientTransport)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `UPDATE processed_messages SET next_attempt_at=now()-interval '1 second' WHERE consumer_name=$1 AND message_id=$2`, firstClaim.ConsumerName, firstClaim.MessageID); err != nil {
		t.Fatal(err)
	}
	claims, err := inbox.Claim(context.Background(), firstClaim.ConsumerName, 1, time.Minute)
	if err != nil || len(claims) != 1 {
		t.Fatalf("reclaim retry: claims=%d err=%v", len(claims), err)
	}
	recovered, err := attempts.Ensure(context.Background(), claims[0])
	if err != nil || recovered.ID != attempt.ID {
		t.Fatalf("recover attempt=%#v err=%v", recovered, err)
	}
	if count, err := attempts.AuthorizeDispatch(context.Background(), claims[0], attempt.ID, 2); err != nil || count != 2 {
		t.Fatalf("second authorization count=%d err=%v", count, err)
	}
	if err := attempts.StageFailure(context.Background(), claims[0], attempt.ID, postgres.PricingFailureRetriesExhausted, 2); err != nil {
		t.Fatal(err)
	}
	if err := inbox.Fail(context.Background(), claims[0], errors.New(postgres.PricingFailureRetriesExhausted), func(ctx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return attempts.FinalizeFailureTx(ctx, tx, claims[0], attempt.ID)
	}); err != nil {
		t.Fatal(err)
	}
	assertPricingOrderState(t, pool, attempt.OrderID, "FAILED", 3)
	assertPricingFailedEvent(t, pool, claims[0], attempt.OrderID, postgres.PricingFailureRetriesExhausted, 2)
}

func TestPostgresPricingFinalizationRejectsStaleClaim(t *testing.T) {
	pool, inbox, attempts, claim := newPricingClaim(t, "SKU-FINALIZE-STALE")
	attempt, _ := stageReadyQuote(t, inbox, attempts, claim)
	if _, err := pool.Exec(context.Background(), `UPDATE processed_messages SET lease_expires_at=now()-interval '1 second' WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := inbox.Claim(context.Background(), claim.ConsumerName, 1, time.Minute)
	if err != nil || len(reclaimed) != 1 || reclaimed[0].ClaimToken == claim.ClaimToken {
		t.Fatalf("reclaim expired claim: claims=%d err=%v", len(reclaimed), err)
	}
	err = inbox.Complete(context.Background(), claim, func(ctx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return attempts.FinalizeSuccessTx(ctx, tx, claim, attempt.ID)
	})
	if !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("stale success finalization error=%v, want ErrClaimLost", err)
	}
	assertUnfinalizedPricing(t, pool, claim, attempt.ID, "PRICING", 2, "RESPONSE_READY")
}

func TestPostgresPricingFinalizationRejectsForeignAttempt(t *testing.T) {
	pool, inbox, attempts, claim := newPricingClaim(t, "SKU-FINALIZE-OWNER")
	originalAttempt, _ := stageReadyQuote(t, inbox, attempts, claim)
	foreignClaim := newPricingClaimOnPool(t, pool, inbox, "SKU-FINALIZE-FOREIGN")
	foreignAttempt, err := attempts.Ensure(context.Background(), foreignClaim)
	if err != nil {
		t.Fatal(err)
	}
	err = inbox.Complete(context.Background(), claim, func(ctx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return attempts.FinalizeSuccessTx(ctx, tx, claim, foreignAttempt.ID)
	})
	if !errors.Is(err, postgres.ErrPricingAttemptConflict) {
		t.Fatalf("foreign attempt finalization error=%v, want ErrPricingAttemptConflict", err)
	}
	assertUnfinalizedPricing(t, pool, claim, originalAttempt.ID, "PRICING", 2, "RESPONSE_READY")
}

func TestPostgresPricingFinalizationRejectsOrderStateAndVersionConflicts(t *testing.T) {
	for _, test := range []struct {
		name    string
		state   string
		version int64
	}{
		{name: "state", state: "PENDING", version: 1},
		{name: "version", state: "PRICING", version: 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			pool, inbox, attempts, claim := newPricingClaim(t, "SKU-FINALIZE-ORDER-CONFLICT-"+test.name)
			attempt, _ := stageReadyQuote(t, inbox, attempts, claim)
			if _, err := pool.Exec(context.Background(), `UPDATE orders SET state=$2,aggregate_version=$3 WHERE id=$1`, attempt.OrderID, test.state, test.version); err != nil {
				t.Fatal(err)
			}
			err := inbox.Complete(context.Background(), claim, func(ctx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
				return attempts.FinalizeSuccessTx(ctx, tx, claim, attempt.ID)
			})
			if !errors.Is(err, postgres.ErrPricingOrderConflict) {
				t.Fatalf("finalization error=%v, want ErrPricingOrderConflict", err)
			}
			assertUnfinalizedPricing(t, pool, claim, attempt.ID, test.state, test.version, "RESPONSE_READY")
		})
	}
}

func TestPostgresPricingFinalizationRejectsInconsistentStagedResponse(t *testing.T) {
	pool, inbox, attempts, claim := newPricingClaim(t, "SKU-FINALIZE-BAD-RESPONSE")
	attempt, _ := stageReadyQuote(t, inbox, attempts, claim)
	if _, err := pool.Exec(context.Background(), `UPDATE pricing_attempts SET response_payload=jsonb_set(response_payload,'{total_paise}','1'::jsonb) WHERE id=$1`, attempt.ID); err != nil {
		t.Fatal(err)
	}
	err := inbox.Complete(context.Background(), claim, func(ctx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return attempts.FinalizeSuccessTx(ctx, tx, claim, attempt.ID)
	})
	if !errors.Is(err, postgres.ErrPricingOutcomeConflict) {
		t.Fatalf("malformed staged response error=%v, want ErrPricingOutcomeConflict", err)
	}
	assertUnfinalizedPricing(t, pool, claim, attempt.ID, "PRICING", 2, "RESPONSE_READY")
}

func TestPostgresPricingSuccessFinalizationRollsBackAtWriteStages(t *testing.T) {
	for _, test := range []struct {
		name string
		ddl  string
	}{
		{name: "pricing result line", ddl: `CREATE FUNCTION reject_b3_line() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced line insert failure'; END $$; CREATE TRIGGER reject_b3_line BEFORE INSERT ON pricing_result_lines FOR EACH ROW EXECUTE FUNCTION reject_b3_line()`},
		{name: "outbox insert", ddl: `CREATE FUNCTION reject_b3_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.event_type='pricing.completed' THEN RAISE EXCEPTION 'forced outbox insert failure'; END IF; RETURN NEW; END $$; CREATE TRIGGER reject_b3_outbox BEFORE INSERT ON outbox_events FOR EACH ROW EXECUTE FUNCTION reject_b3_outbox()`},
		{name: "inbox completion", ddl: `CREATE FUNCTION reject_b3_inbox_completion() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.status='COMPLETED' THEN RAISE EXCEPTION 'forced inbox completion failure'; END IF; RETURN NEW; END $$; CREATE TRIGGER reject_b3_inbox_completion BEFORE UPDATE ON processed_messages FOR EACH ROW EXECUTE FUNCTION reject_b3_inbox_completion()`},
	} {
		t.Run(test.name, func(t *testing.T) {
			pool, inbox, attempts, claim := newPricingClaim(t, "SKU-FINALIZE-ROLLBACK-"+strings.ReplaceAll(test.name, " ", "-"))
			attempt, _ := stageReadyQuote(t, inbox, attempts, claim)
			if _, err := pool.Exec(context.Background(), test.ddl); err != nil {
				t.Fatal(err)
			}
			err := inbox.Complete(context.Background(), claim, func(ctx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
				return attempts.FinalizeSuccessTx(ctx, tx, claim, attempt.ID)
			})
			if err == nil {
				t.Fatal("expected injected finalization failure")
			}
			assertUnfinalizedPricing(t, pool, claim, attempt.ID, "PRICING", 2, "RESPONSE_READY")
		})
	}
}

func TestPostgresPricingFailureFinalizationRollsBackOnOutboxError(t *testing.T) {
	pool, inbox, attempts, claim := newPricingClaim(t, "SKU-FAILURE-FINALIZE-ROLLBACK")
	attempt, err := attempts.Ensure(context.Background(), claim)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := attempts.AuthorizeDispatch(context.Background(), claim, attempt.ID, 2); err != nil {
		t.Fatal(err)
	}
	if err := attempts.StageFailure(context.Background(), claim, attempt.ID, postgres.PricingFailureUnknownSKU, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `CREATE FUNCTION reject_b3_failed_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.event_type='pricing.failed' THEN RAISE EXCEPTION 'forced failure outbox error'; END IF; RETURN NEW; END $$; CREATE TRIGGER reject_b3_failed_outbox BEFORE INSERT ON outbox_events FOR EACH ROW EXECUTE FUNCTION reject_b3_failed_outbox()`); err != nil {
		t.Fatal(err)
	}
	err = inbox.Fail(context.Background(), claim, errors.New(postgres.PricingFailureUnknownSKU), func(ctx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return attempts.FinalizeFailureTx(ctx, tx, claim, attempt.ID)
	})
	if err == nil {
		t.Fatal("expected injected failure outbox error")
	}
	assertUnfinalizedPricing(t, pool, claim, attempt.ID, "PRICING", 2, "FAILURE_READY")
}

func stageReadyQuote(t *testing.T, inbox *postgres.Inbox, attempts *postgres.PricingAttempts, claim postgres.InboxClaim) (postgres.PricingAttempt, pricingcontract.QuoteResponse) {
	t.Helper()
	attempt, err := attempts.Ensure(context.Background(), claim)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := attempts.AuthorizeDispatch(context.Background(), claim, attempt.ID, 3); err != nil {
		t.Fatal(err)
	}
	response := testPricingResponse(attempt.Request)
	if err := attempts.StageResponse(context.Background(), claim, attempt.ID, response); err != nil {
		t.Fatal(err)
	}
	return attempt, response
}

func assertPricingFailedEvent(t *testing.T, pool *pgxpool.Pool, claim postgres.InboxClaim, orderID, failureCode string, dispatchCount int) {
	t.Helper()
	var payload string
	if err := pool.QueryRow(context.Background(), `SELECT payload::text FROM outbox_events WHERE aggregate_id=$1 AND event_type='pricing.failed'`, orderID).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	event, err := eventcontract.Unmarshal([]byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	var data domain.PricingFailedData
	if err := json.Unmarshal(event.Data, &data); err != nil {
		t.Fatal(err)
	}
	if event.Type != domain.EventPricingFailed || event.SchemaVersion != 1 || event.Aggregate.Type != "order" || event.Aggregate.ID != orderID || event.Aggregate.Version != 3 || event.CorrelationID != claim.Event.CorrelationID || event.CausationID == nil || *event.CausationID != claim.Event.ID || data.OrderID != orderID || data.FailureCode != failureCode || data.Retryable || data.AttemptCount != dispatchCount {
		t.Fatalf("pricing.failed event mismatch: envelope=%#v data=%#v", event, data)
	}
}

func assertUnfinalizedPricing(t *testing.T, pool *pgxpool.Pool, claim postgres.InboxClaim, attemptID, expectedOrderState string, expectedVersion int64, expectedAttemptState string) {
	t.Helper()
	var orderState, attemptState, inboxStatus string
	var orderVersion int64
	var resultCount, lineCount, eventCount int
	if err := pool.QueryRow(context.Background(), `SELECT o.state,o.aggregate_version,a.status,p.status,
		(SELECT count(*) FROM pricing_results r WHERE r.order_id=o.id),
		(SELECT count(*) FROM pricing_result_lines l WHERE l.order_id=o.id),
		(SELECT count(*) FROM outbox_events e WHERE e.aggregate_id=o.id AND e.event_type IN ('pricing.completed','pricing.failed'))
		FROM orders o JOIN pricing_attempts a ON a.order_id=o.id JOIN processed_messages p ON p.message_id=a.source_message_id
		WHERE o.id=$1 AND a.id=$2 AND p.consumer_name=$3 AND p.message_id=$4`, claim.Event.Aggregate.ID, attemptID, claim.ConsumerName, claim.MessageID).Scan(&orderState, &orderVersion, &attemptState, &inboxStatus, &resultCount, &lineCount, &eventCount); err != nil {
		t.Fatal(err)
	}
	if orderState != expectedOrderState || orderVersion != expectedVersion || attemptState != expectedAttemptState || inboxStatus != "PROCESSING" || resultCount != 0 || lineCount != 0 || eventCount != 0 {
		t.Fatalf("failed finalization was partially persisted: order=%s/%d attempt=%s inbox=%s results=%d lines=%d events=%d", orderState, orderVersion, attemptState, inboxStatus, resultCount, lineCount, eventCount)
	}
}

func newPricingClaimOnPool(t *testing.T, pool *pgxpool.Pool, inbox *postgres.Inbox, sku string) postgres.InboxClaim {
	t.Helper()
	ctx := context.Background()
	request := domain.CreateOrder{Currency: "INR", Items: []domain.CreateOrderItem{{SKU: sku, Quantity: 2}}}
	hash, err := postgres.RequestHash(request)
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := postgres.NewStore(pool, 3*time.Second).AcceptOrder(ctx, "pricing-finalization-test-"+sku, request, hash)
	if err != nil {
		t.Fatal(err)
	}
	var payload string
	if err := pool.QueryRow(ctx, `SELECT payload::text FROM outbox_events WHERE aggregate_id=$1 AND event_type='order.created'`, accepted.OrderID).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if _, err := inbox.Receive(ctx, "pricing-worker-test", []byte(payload)); err != nil {
		t.Fatal(err)
	}
	claims, err := inbox.Claim(ctx, "pricing-worker-test", 1, time.Minute)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claim second pricing event: claims=%d err=%v", len(claims), err)
	}
	return claims[0]
}

func waitForPricingFinalization(t *testing.T, pool *pgxpool.Pool, messageID, attemptStatus, orderStatus, inboxStatus string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var actualAttempt, actualOrder, actualInbox string
		err := pool.QueryRow(context.Background(), `SELECT a.status,o.state,p.status FROM pricing_attempts a JOIN orders o ON o.id=a.order_id JOIN processed_messages p ON p.message_id=a.source_message_id WHERE a.source_message_id=$1`, messageID).Scan(&actualAttempt, &actualOrder, &actualInbox)
		if err == nil && actualAttempt == attemptStatus && actualOrder == orderStatus && actualInbox == inboxStatus {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("pricing event %s did not finalize as attempt=%s order=%s inbox=%s", messageID, attemptStatus, orderStatus, inboxStatus)
}

func pricingWorkerServer(t *testing.T, handler func(http.ResponseWriter, *http.Request, int32)) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := calls.Add(1)
		handler(w, r, call)
	}))
	t.Cleanup(server.Close)
	return server, &calls
}

func newPricingWorkerForTest(t *testing.T, inbox *postgres.Inbox, attempts *postgres.PricingAttempts, apiURL string, maxDispatches int) *pricingworker.Worker {
	return newPricingWorkerWithTimeout(t, inbox, attempts, apiURL, maxDispatches, 3*time.Second)
}

func newPricingWorkerWithTimeout(t *testing.T, inbox *postgres.Inbox, attempts *postgres.PricingAttempts, apiURL string, maxDispatches int, httpTimeout time.Duration) *pricingworker.Worker {
	t.Helper()
	client, err := pricingclient.New(apiURL, httpTimeout, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.PricingWorkerConfig{
		ConsumerGroup: "pricing-worker-integration", InboxConsumer: "pricing-worker-test",
		ScannerInterval: 10 * time.Millisecond, Concurrency: 2, ClaimBatchSize: 2,
		DatabaseQueryTimeout: 3 * time.Second, LeaseDuration: time.Minute, LeaseRenewal: 5 * time.Second,
		MaximumDispatches: maxDispatches, RetryBaseDelay: time.Millisecond, RetryMaximumDelay: time.Second,
		ShutdownGrace: time.Second,
	}
	worker, err := pricingworker.New(inbox, attempts, client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return worker
}
