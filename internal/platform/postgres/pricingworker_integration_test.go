package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	attempt, err := attempts.Ensure(context.Background(), claim)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := attempts.Load(context.Background(), claim, attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	var observedKey string
	select {
	case observedKey = <-idempotencyHeader:
	case <-time.After(3 * time.Second):
		t.Fatal("pricing API did not report the idempotency key")
	}
	if calls.Load() != 1 || observedKey != attempt.IdempotencyKey || loaded.Status != "RESPONSE_READY" || loaded.RequestAttemptCount != 1 || loaded.DispatchInFlight {
		t.Fatalf("unexpected durable worker result: calls=%d key_match=%v attempt=%#v", calls.Load(), observedKey == attempt.IdempotencyKey, loaded)
	}
	var status string
	var inboxClaims int
	if err := pool.QueryRow(context.Background(), `SELECT status,attempt_count FROM processed_messages WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID).Scan(&status, &inboxClaims); err != nil {
		t.Fatal(err)
	}
	if status != "PROCESSING" || inboxClaims != 1 {
		t.Fatalf("worker prematurely completed inbox or confused counters: status=%s inbox_claims=%d", status, inboxClaims)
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
	if err := pool.QueryRow(context.Background(), `SELECT id::text,idempotency_key,request_attempt_count,status,dispatch_in_flight FROM pricing_attempts WHERE order_id=$1 AND source_message_id=$2`, firstClaim.Event.Aggregate.ID, firstClaim.MessageID).Scan(&firstAttempt.ID, &firstAttempt.IdempotencyKey, &firstAttempt.RequestAttemptCount, &firstAttempt.Status, &firstAttempt.DispatchInFlight); err != nil {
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
	secondAttempt, err := attempts.Ensure(context.Background(), secondClaims[0])
	if err != nil {
		t.Fatal(err)
	}
	var secondInboxClaims int
	if err := pool.QueryRow(context.Background(), `SELECT attempt_count FROM processed_messages WHERE consumer_name=$1 AND message_id=$2`, firstClaim.ConsumerName, firstClaim.MessageID).Scan(&secondInboxClaims); err != nil {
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
	if secondClaims[0].Attempt != 2 || secondInboxClaims != 2 || secondAttempt.RequestAttemptCount != 2 || firstAttempt.ID != secondAttempt.ID || firstAttempt.IdempotencyKey != secondAttempt.IdempotencyKey || calls.Load() != 2 || secondAttempt.Status != "RESPONSE_READY" {
		t.Fatalf("recovery changed identity or conflated counters: first=%#v second=%#v inbox_claims=%d calls=%d", firstAttempt, secondAttempt, secondInboxClaims, calls.Load())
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
	ready, err := attempts.Ensure(context.Background(), reclaimed[0])
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || ready.Status != "FAILURE_READY" || ready.TerminalFailureCode != postgres.PricingFailureRetriesExhausted || ready.RequestAttemptCount != 1 {
		t.Fatalf("final dispatch was retried or not exhausted: calls=%d attempt=%#v", calls.Load(), ready)
	}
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
			_, inbox, attempts, claim := newPricingClaim(t, "SKU-WORKER-READY-"+outcome)
			attempt, err := attempts.Ensure(context.Background(), claim)
			if err != nil {
				t.Fatal(err)
			}
			if outcome == "RESPONSE_READY" {
				if _, err := attempts.AuthorizeDispatch(context.Background(), claim, attempt.ID, 3); err != nil {
					t.Fatal(err)
				}
				if err := attempts.StageResponse(context.Background(), claim, attempt.ID, testPricingResponse(attempt.Request)); err != nil {
					t.Fatal(err)
				}
			} else if err := attempts.StageFailure(context.Background(), claim, attempt.ID, postgres.PricingFailurePermanentAPI, 3); err != nil {
				t.Fatal(err)
			}
			server, calls := pricingWorkerServer(t, func(w http.ResponseWriter, _ *http.Request, _ int32) {
				http.Error(w, "must not be called", http.StatusInternalServerError)
			})
			defer server.Close()
			worker := newPricingWorkerForTest(t, inbox, attempts, server.URL, 3)
			if err := worker.ProcessClaim(context.Background(), claim); err != nil {
				t.Fatal(err)
			}
			loaded, err := attempts.Load(context.Background(), claim, attempt.ID)
			if err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 0 || loaded.Status != outcome {
				t.Fatalf("ready outcome was redispatched: calls=%d status=%s", calls.Load(), loaded.Status)
			}
		})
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
			waitForPricingAttempt(t, pool, claim.Event.ID, "RESPONSE_READY")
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

func waitForPricingAttempt(t *testing.T, pool *pgxpool.Pool, messageID, status string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var actual string
		err := pool.QueryRow(context.Background(), `SELECT status FROM pricing_attempts WHERE source_message_id=$1`, messageID).Scan(&actual)
		if err == nil && actual == status {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("pricing attempt %s did not reach %s", messageID, status)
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
