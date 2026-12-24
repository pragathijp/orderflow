package pricingworker

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/platform/config"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
	"github.com/pragathijp/orderflow/internal/pricingclient"
	"github.com/pragathijp/orderflow/internal/pricingcontract"
)

type testInbox struct {
	mu                  sync.Mutex
	completed           int
	retried             int
	renewErr            error
	retryCallbackErr    error
	claimFunc           func(context.Context, string, int, time.Duration) ([]postgres.InboxClaim, error)
	dispositionReason   string
	dispositionCurrency string
	dispositionDetail   string
	dispositionErr      error
}

func (i *testInbox) Receive(context.Context, string, []byte) (bool, error) { return false, nil }
func (i *testInbox) Claim(ctx context.Context, consumer string, limit int, lease time.Duration) ([]postgres.InboxClaim, error) {
	if i.claimFunc != nil {
		return i.claimFunc(ctx, consumer, limit, lease)
	}
	return nil, nil
}
func (i *testInbox) Renew(ctx context.Context, _ postgres.InboxClaim, _ time.Duration) (time.Time, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.renewErr != nil {
		return time.Time{}, i.renewErr
	}
	return time.Now().Add(time.Minute), nil
}
func (i *testInbox) Complete(_ context.Context, _ postgres.InboxClaim, _ func(context.Context, pgx.Tx, domain.EventEnvelope) error) error {
	i.mu.Lock()
	i.completed++
	i.mu.Unlock()
	return nil
}
func (i *testInbox) RecordDisposition(_ context.Context, _ postgres.InboxClaim, reason, currency, detail string) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.dispositionReason, i.dispositionCurrency, i.dispositionDetail = reason, currency, detail
	return i.dispositionErr
}
func (i *testInbox) RetryWith(_ context.Context, _ postgres.InboxClaim, _ time.Duration, _ error, callback func(context.Context, pgx.Tx) error) error {
	i.mu.Lock()
	i.retried++
	i.mu.Unlock()
	if i.retryCallbackErr != nil {
		return i.retryCallbackErr
	}
	if callback == nil {
		return errors.New("missing retry callback")
	}
	return callback(context.Background(), nil)
}

type testAttempts struct {
	attempt        postgres.PricingAttempt
	ensureErr      error
	dispatches     int
	stagedResponse int
	stagedFailure  string
	transientCode  string
	stageErr       error
	ensureCalls    int
}

func (a *testAttempts) Ensure(context.Context, postgres.InboxClaim) (postgres.PricingAttempt, error) {
	a.ensureCalls++
	return a.attempt, a.ensureErr
}
func (a *testAttempts) AuthorizeDispatch(_ context.Context, _ postgres.InboxClaim, _ string, _ int) (int, error) {
	a.dispatches++
	return a.dispatches, nil
}
func (a *testAttempts) StageResponse(context.Context, postgres.InboxClaim, string, pricingcontract.QuoteResponse) error {
	a.stagedResponse++
	return a.stageErr
}
func (a *testAttempts) StageFailure(_ context.Context, _ postgres.InboxClaim, _ string, code string, _ int) error {
	a.stagedFailure = code
	return a.stageErr
}
func (a *testAttempts) RecordTransientFailureTx(_ context.Context, _ pgx.Tx, _ postgres.InboxClaim, _ string, code string) error {
	a.transientCode = code
	return a.stageErr
}

type testClient struct {
	response pricingcontract.QuoteResponse
	err      error
	key      string
	request  pricingcontract.QuoteRequest
	called   int
	block    bool
	started  chan struct{}
}

func (c *testClient) Quote(ctx context.Context, req pricingcontract.QuoteRequest, key string) (pricingcontract.QuoteResponse, error) {
	c.called++
	c.key = key
	c.request = req
	if c.block {
		if c.started != nil {
			select {
			case c.started <- struct{}{}:
			default:
			}
		}
		<-ctx.Done()
		return pricingcontract.QuoteResponse{}, &pricingclient.ClientError{Kind: pricingclient.ErrorCancelled}
	}
	return c.response, c.err
}

func workerFixture(t *testing.T) (*Worker, *testInbox, *testAttempts, *testClient, postgres.InboxClaim) {
	t.Helper()
	data, _ := json.Marshal(domain.OrderCreatedData{OrderID: "order-1", Currency: "INR", Items: []domain.CreateOrderItem{{SKU: "SKU-1", Quantity: 2}}})
	claim := postgres.InboxClaim{ConsumerName: "pricing-inbox", MessageID: "event-1", ClaimToken: "claim-1", Event: domain.EventEnvelope{ID: "event-1", Type: "order.created", Aggregate: domain.EventAggregate{Type: "order", ID: "order-1", Version: 1}, Data: data}}
	request := pricingcontract.QuoteRequest{OrderID: "order-1", PricingAttemptID: "attempt-1", Currency: "INR", Items: []pricingcontract.QuoteItem{{LineNumber: 1, SKU: "SKU-1", Quantity: 2}}}
	key, _ := pricingcontract.IdempotencyKey(request)
	inbox := &testInbox{}
	attempts := &testAttempts{attempt: postgres.PricingAttempt{ID: "attempt-1", OrderID: "order-1", SourceMessageID: "event-1", Request: request, IdempotencyKey: key, Status: "PENDING"}}
	client := &testClient{response: pricingcontract.QuoteResponse{OrderID: "order-1", PricingAttemptID: "attempt-1", Currency: "INR"}}
	cfg := config.PricingWorkerConfig{ConsumerGroup: "pricing-group", InboxConsumer: "pricing-inbox", ScannerInterval: time.Millisecond, Concurrency: 1, ClaimBatchSize: 1, DatabaseQueryTimeout: time.Millisecond, LeaseDuration: 100 * time.Millisecond, LeaseRenewal: 10 * time.Millisecond, MaximumDispatches: 3, RetryBaseDelay: time.Millisecond, RetryMaximumDelay: time.Second, ShutdownGrace: time.Second}
	w, err := New(inbox, attempts, client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return w, inbox, attempts, client, claim
}

func TestProcessClaimSuccessUsesStableKeyAndStagesResponse(t *testing.T) {
	w, _, attempts, client, claim := workerFixture(t)
	if err := w.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if client.called != 1 || client.key != attempts.attempt.IdempotencyKey || client.request.PricingAttemptID != attempts.attempt.ID || attempts.stagedResponse != 1 || attempts.stagedFailure != "" {
		t.Fatalf("unexpected success path: client=%#v attempts=%#v", client, attempts)
	}
}

func TestPermanentPricingErrorStagesStableFailure(t *testing.T) {
	w, _, attempts, client, claim := workerFixture(t)
	client.err = &pricingclient.ClientError{Kind: pricingclient.ErrorPermanentAPI, Code: postgres.PricingFailureUnknownSKU}
	if err := w.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if attempts.stagedFailure != postgres.PricingFailureUnknownSKU || attempts.stagedResponse != 0 {
		t.Fatalf("unexpected permanent failure handling: %#v", attempts)
	}
}

func TestRetryableFailuresAndMalformedResponseUseBoundedTransientPath(t *testing.T) {
	for _, kind := range []pricingclient.ErrorKind{pricingclient.ErrorTransport, pricingclient.ErrorTimeout, pricingclient.ErrorRetryableAPI, pricingclient.ErrorMalformedResponse} {
		t.Run(string(kind), func(t *testing.T) {
			w, inbox, attempts, client, claim := workerFixture(t)
			client.err = &pricingclient.ClientError{Kind: kind, Retryable: kind != pricingclient.ErrorMalformedResponse}
			if err := w.ProcessClaim(context.Background(), claim); err != nil {
				t.Fatal(err)
			}
			if inbox.retried != 1 || attempts.transientCode == "" {
				t.Fatalf("retry transition missing: inbox=%#v attempts=%#v", inbox, attempts)
			}
		})
	}
}

func TestDispatchExhaustionStagesExistingStableCode(t *testing.T) {
	w, _, attempts, client, claim := workerFixture(t)
	attempts.attempt.RequestAttemptCount = 3
	if err := w.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if client.called != 0 || attempts.stagedFailure != postgres.PricingFailureRetriesExhausted {
		t.Fatalf("unexpected exhaustion: client calls=%d failure=%s", client.called, attempts.stagedFailure)
	}
}

func TestReadyOutcomesNeverRedispatch(t *testing.T) {
	for _, status := range []string{"RESPONSE_READY", "FAILURE_READY"} {
		t.Run(status, func(t *testing.T) {
			w, _, attempts, client, claim := workerFixture(t)
			attempts.attempt.Status = status
			if err := w.ProcessClaim(context.Background(), claim); err != nil {
				t.Fatal(err)
			}
			if client.called != 0 || attempts.dispatches != 0 {
				t.Fatalf("ready outcome redispatched: calls=%d dispatches=%d", client.called, attempts.dispatches)
			}
		})
	}
}

func TestLeaseLossCancelsRequestAndPreventsStaging(t *testing.T) {
	w, inbox, attempts, client, claim := workerFixture(t)
	inbox.renewErr = postgres.ErrClaimLost
	client.block = true
	errCh := make(chan error, 1)
	go func() { errCh <- w.ProcessClaim(context.Background(), claim) }()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected lease loss error")
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not stop after lease loss")
	}
	if client.called != 1 || attempts.stagedResponse != 0 {
		t.Fatalf("work continued after lease loss: calls=%d staged=%d", client.called, attempts.stagedResponse)
	}
}

func TestCancellationLeavesAmbiguousDispatchRecoverable(t *testing.T) {
	w, _, attempts, client, claim := workerFixture(t)
	client.block = true
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(15 * time.Millisecond); cancel() }()
	err := w.ProcessClaim(ctx, claim)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	if attempts.stagedResponse != 0 || attempts.stagedFailure != "" || attempts.transientCode != "" {
		t.Fatalf("cancellation incorrectly finalized dispatch: %#v", attempts)
	}
}

func TestUnsupportedEventIsNotAcknowledgedAsNoop(t *testing.T) {
	w, inbox, _, client, claim := workerFixture(t)
	claim.Event.Type = "inventory.reserved"
	err := w.ProcessClaim(context.Background(), claim)
	if err == nil || inbox.completed != 0 || client.called != 0 {
		t.Fatalf("unsupported event was swallowed: err=%v completed=%d api=%d", err, inbox.completed, client.called)
	}
}

func TestHistoricalNonINROrderIsNeverSentToPricingAPI(t *testing.T) {
	w, inbox, attempts, client, claim := workerFixture(t)
	var data domain.OrderCreatedData
	if err := json.Unmarshal(claim.Event.Data, &data); err != nil {
		t.Fatal(err)
	}
	data.Currency = "USD"
	claim.Event.Data, _ = json.Marshal(data)
	if err := w.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if client.called != 0 || attempts.dispatches != 0 || attempts.ensureCalls != 0 || attempts.stagedFailure != "" {
		t.Fatalf("non-INR order was priced or given an unsupported outcome: calls=%d dispatches=%d ensure=%d failure=%q", client.called, attempts.dispatches, attempts.ensureCalls, attempts.stagedFailure)
	}
	if inbox.dispositionReason != postgres.DispositionUnsupportedCurrency || inbox.dispositionCurrency != "USD" || inbox.dispositionDetail == "" {
		t.Fatalf("unsupported currency disposition was not recorded: %#v", inbox)
	}
}

func TestKnownPricingEventIsWorkerScopedNoop(t *testing.T) {
	w, inbox, _, client, claim := workerFixture(t)
	claim.Event.Type = domain.EventPricingCompleted
	if err := w.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if inbox.completed != 1 || client.called != 0 {
		t.Fatalf("unexpected no-op handling: completed=%d API=%d", inbox.completed, client.called)
	}
}

func TestNewRejectsEmptyKafkaConsumerGroup(t *testing.T) {
	w, inbox, attempts, client, _ := workerFixture(t)
	cfg := w.cfg
	cfg.ConsumerGroup = "  "
	if _, err := New(inbox, attempts, client, cfg); err == nil {
		t.Fatal("expected empty pricing worker Kafka group to be rejected")
	}
}

func TestRunRetriesClaimFailuresWithBoundedBackoff(t *testing.T) {
	w, inbox, _, _, _ := workerFixture(t)
	w.cfg.ScannerInterval = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	inbox.claimFunc = func(ctx context.Context, _ string, _ int, _ time.Duration) ([]postgres.InboxClaim, error) {
		calls++
		if calls < 3 {
			return nil, errors.New("temporary database failure")
		}
		cancel()
		return nil, nil
	}
	started := time.Now()
	if err := w.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if calls != 3 {
		t.Fatalf("scanner stopped or retried unexpectedly: claim calls=%d", calls)
	}
	if elapsed := time.Since(started); elapsed < 25*time.Millisecond || elapsed > time.Second {
		t.Fatalf("claim retry backoff was not bounded as expected: %s", elapsed)
	}
}

func TestRunStopsClaimRetryWhenContextIsCancelled(t *testing.T) {
	w, inbox, _, _, _ := workerFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	inbox.claimFunc = func(context.Context, string, int, time.Duration) ([]postgres.InboxClaim, error) {
		calls++
		cancel()
		return nil, errors.New("database unavailable")
	}
	if err := w.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("scanner retried after cancellation: claim calls=%d", calls)
	}
}

func TestRunShutdownCancelsActiveWorkAtGraceDeadline(t *testing.T) {
	w, inbox, _, client, claim := workerFixture(t)
	w.cfg.ShutdownGrace = 40 * time.Millisecond
	client.block = true
	client.started = make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	claims := 0
	inbox.claimFunc = func(context.Context, string, int, time.Duration) ([]postgres.InboxClaim, error) {
		claims++
		if claims == 1 {
			return []postgres.InboxClaim{claim}, nil
		}
		return nil, nil
	}
	runDone := make(chan error, 1)
	go func() { runDone <- w.Run(ctx) }()
	select {
	case <-client.started:
	case <-time.After(time.Second):
		t.Fatal("worker did not start active processing")
	}
	shutdownAt := time.Now()
	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not stop after shutdown grace deadline")
	}
	if elapsed := time.Since(shutdownAt); elapsed < 30*time.Millisecond || elapsed > 500*time.Millisecond {
		t.Fatalf("worker did not honor shutdown grace: %s", elapsed)
	}
}
