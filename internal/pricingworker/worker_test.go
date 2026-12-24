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
	failed              int
	retried             int
	renewErr            error
	renewCalls          int
	renewAfterTerminal  int
	terminalizing       bool
	lastFailureCause    string
	renewNotify         chan struct{}
	renewBlock          <-chan struct{}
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
	i.renewCalls++
	if i.terminalizing || i.completed > 0 || i.failed > 0 {
		i.renewAfterTerminal++
		i.mu.Unlock()
		return time.Time{}, postgres.ErrClaimLost
	}
	if i.renewErr != nil {
		err := i.renewErr
		i.mu.Unlock()
		return time.Time{}, err
	}
	notify, block := i.renewNotify, i.renewBlock
	i.mu.Unlock()
	if notify != nil {
		select {
		case notify <- struct{}{}:
		default:
		}
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return time.Time{}, ctx.Err()
		}
	}
	return time.Now().Add(time.Minute), nil
}
func (i *testInbox) Complete(ctx context.Context, claim postgres.InboxClaim, business func(context.Context, pgx.Tx, domain.EventEnvelope) error) error {
	i.mu.Lock()
	i.terminalizing = true
	i.mu.Unlock()
	if business != nil {
		if err := business(ctx, nil, claim.Event); err != nil {
			i.mu.Lock()
			i.terminalizing = false
			i.mu.Unlock()
			return err
		}
	}
	i.mu.Lock()
	i.completed++
	i.terminalizing = false
	i.mu.Unlock()
	return nil
}
func (i *testInbox) Fail(ctx context.Context, claim postgres.InboxClaim, cause error, business func(context.Context, pgx.Tx, domain.EventEnvelope) error) error {
	if cause == nil {
		return errors.New("missing failure cause")
	}
	i.mu.Lock()
	i.terminalizing = true
	i.lastFailureCause = cause.Error()
	i.mu.Unlock()
	if business != nil {
		if err := business(ctx, nil, claim.Event); err != nil {
			i.mu.Lock()
			i.terminalizing = false
			i.mu.Unlock()
			return err
		}
	}
	i.mu.Lock()
	i.failed++
	i.terminalizing = false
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
	finalizeErr    error
	finalized      int
	failed         int
	finalizedID    string
	failedID       string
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
func (a *testAttempts) FinalizeSuccessTx(_ context.Context, _ pgx.Tx, _ postgres.InboxClaim, attemptID string) error {
	a.finalized++
	a.finalizedID = attemptID
	return a.finalizeErr
}
func (a *testAttempts) FinalizeFailureTx(_ context.Context, _ pgx.Tx, _ postgres.InboxClaim, attemptID string) error {
	a.failed++
	a.failedID = attemptID
	return a.finalizeErr
}

type testClient struct {
	response pricingcontract.QuoteResponse
	err      error
	key      string
	request  pricingcontract.QuoteRequest
	called   int
	block    bool
	started  chan struct{}
	release  <-chan struct{}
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
	if c.release != nil {
		if c.started != nil {
			select {
			case c.started <- struct{}{}:
			default:
			}
		}
		select {
		case <-c.release:
		case <-ctx.Done():
			return pricingcontract.QuoteResponse{}, &pricingclient.ClientError{Kind: pricingclient.ErrorCancelled}
		}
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

func TestProcessClaimSuccessUsesStableKeyAndFinalizes(t *testing.T) {
	w, inbox, attempts, client, claim := workerFixture(t)
	if err := w.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if client.called != 1 || client.key != attempts.attempt.IdempotencyKey || client.request.PricingAttemptID != attempts.attempt.ID || attempts.stagedResponse != 1 || attempts.stagedFailure != "" || attempts.finalized != 1 || attempts.finalizedID != attempts.attempt.ID || inbox.completed != 1 {
		t.Fatalf("unexpected success path: client=%#v attempts=%#v", client, attempts)
	}
}

func TestPricingStartFailurePreventsDispatch(t *testing.T) {
	w, _, attempts, client, claim := workerFixture(t)
	attempts.ensureErr = errors.New("pricing start transaction failed")
	if err := w.ProcessClaim(context.Background(), claim); !errors.Is(err, attempts.ensureErr) {
		t.Fatalf("ProcessClaim error=%v, want pricing start transaction error", err)
	}
	if client.called != 0 || attempts.dispatches != 0 {
		t.Fatalf("worker dispatched before pricing start succeeded: API calls=%d dispatch authorizations=%d", client.called, attempts.dispatches)
	}
}

func TestPermanentPricingErrorFinalizesStableFailure(t *testing.T) {
	w, inbox, attempts, client, claim := workerFixture(t)
	client.err = &pricingclient.ClientError{Kind: pricingclient.ErrorPermanentAPI, Code: postgres.PricingFailureUnknownSKU}
	if err := w.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if attempts.stagedFailure != postgres.PricingFailureUnknownSKU || attempts.stagedResponse != 0 || attempts.failed != 1 || attempts.failedID != attempts.attempt.ID || inbox.failed != 1 || inbox.lastFailureCause != postgres.PricingFailureUnknownSKU {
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

func TestDispatchExhaustionFinalizesExistingStableCode(t *testing.T) {
	w, inbox, attempts, client, claim := workerFixture(t)
	attempts.attempt.RequestAttemptCount = 3
	if err := w.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if client.called != 0 || attempts.stagedFailure != postgres.PricingFailureRetriesExhausted || attempts.failed != 1 || inbox.lastFailureCause != postgres.PricingFailureRetriesExhausted {
		t.Fatalf("unexpected exhaustion: client calls=%d failure=%s", client.called, attempts.stagedFailure)
	}
}

func TestReadyOutcomesNeverRedispatch(t *testing.T) {
	for _, status := range []string{"RESPONSE_READY", "FAILURE_READY"} {
		t.Run(status, func(t *testing.T) {
			w, inbox, attempts, client, claim := workerFixture(t)
			attempts.attempt.Status = status
			attempts.attempt.TerminalFailureCode = postgres.PricingFailurePermanentAPI
			if err := w.ProcessClaim(context.Background(), claim); err != nil {
				t.Fatal(err)
			}
			if client.called != 0 || attempts.dispatches != 0 {
				t.Fatalf("ready outcome redispatched: calls=%d dispatches=%d", client.called, attempts.dispatches)
			}
			if status == "RESPONSE_READY" && (attempts.finalized != 1 || inbox.completed != 1) {
				t.Fatalf("response-ready outcome was not finalized: attempt=%#v inbox=%#v", attempts, inbox)
			}
			if status == "FAILURE_READY" && (attempts.failed != 1 || inbox.failed != 1 || inbox.lastFailureCause != postgres.PricingFailurePermanentAPI) {
				t.Fatalf("failure-ready outcome was not finalized: attempt=%#v inbox=%#v", attempts, inbox)
			}
		})
	}
}

func TestFinalizationErrorIsReturnedAfterOutcomeStaging(t *testing.T) {
	w, inbox, attempts, client, claim := workerFixture(t)
	wantErr := errors.New("injected finalization failure")
	attempts.finalizeErr = wantErr
	err := w.ProcessClaim(context.Background(), claim)
	if !errors.Is(err, wantErr) {
		t.Fatalf("ProcessClaim error=%v, want finalization error", err)
	}
	if client.called != 1 || attempts.stagedResponse != 1 || attempts.finalized != 1 || inbox.completed != 0 {
		t.Fatalf("finalization error lost the staged outcome or was swallowed: client=%#v attempts=%#v inbox=%#v", client, attempts, inbox)
	}
}

func TestHeartbeatStopsBeforeSuccessfulTerminalization(t *testing.T) {
	w, inbox, attempts, client, claim := workerFixture(t)
	w.cfg.LeaseRenewal = 5 * time.Millisecond
	clientStarted := make(chan struct{}, 1)
	clientRelease := make(chan struct{})
	renewRelease := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var clientReleaseOnce, renewReleaseOnce sync.Once
	releaseClient := func() { clientReleaseOnce.Do(func() { close(clientRelease) }) }
	releaseRenewal := func() { renewReleaseOnce.Do(func() { close(renewRelease) }) }
	defer func() {
		releaseClient()
		releaseRenewal()
	}()
	client.started = clientStarted
	client.release = clientRelease
	inbox.renewNotify = make(chan struct{}, 1)
	inbox.renewBlock = renewRelease
	result := make(chan error, 1)
	go func() { result <- w.ProcessClaim(ctx, claim) }()
	select {
	case <-clientStarted:
	case <-time.After(time.Second):
		t.Fatal("pricing request did not start")
	}
	select {
	case <-inbox.renewNotify:
	case <-time.After(time.Second):
		t.Fatal("lease heartbeat did not start")
	}
	releaseClient()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("processing returned before the in-flight heartbeat was released")
		}
	case <-time.After(20 * time.Millisecond):
	}
	releaseRenewal()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("successful finalization was reported as a heartbeat failure: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not finish after heartbeat release")
	}
	inbox.mu.Lock()
	defer inbox.mu.Unlock()
	if attempts.finalized != 1 || inbox.completed != 1 || inbox.renewAfterTerminal != 0 {
		t.Fatalf("terminalization raced a lease renewal: finalized=%d completed=%d renew_after_terminal=%d", attempts.finalized, inbox.completed, inbox.renewAfterTerminal)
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
