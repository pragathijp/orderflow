package inventoryworker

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
)

type testInbox struct {
	mu                sync.Mutex
	received          int
	completed         int
	failed            int
	retried           int
	renewErr          error
	disposition       int
	dispositionReason string
	dispositionDetail string
	dispositionErr    error
	retryDelay        time.Duration
	completeErr       error
	renewNotify       chan struct{}
	renewBlock        chan struct{}
}

func (i *testInbox) Receive(context.Context, string, []byte) (bool, error) {
	i.received++
	return false, nil
}
func (i *testInbox) Claim(context.Context, string, int, time.Duration) ([]postgres.InboxClaim, error) {
	return nil, nil
}
func (i *testInbox) Renew(ctx context.Context, _ postgres.InboxClaim, _ time.Duration) (time.Time, error) {
	i.mu.Lock()
	renewErr := i.renewErr
	i.mu.Unlock()
	if renewErr != nil {
		if i.renewNotify != nil {
			select {
			case i.renewNotify <- struct{}{}:
			default:
			}
		}
		if i.renewBlock != nil {
			select {
			case <-i.renewBlock:
			case <-ctx.Done():
				return time.Time{}, ctx.Err()
			}
		}
		return time.Time{}, renewErr
	}
	return time.Now().Add(time.Minute), nil
}
func (i *testInbox) Complete(ctx context.Context, claim postgres.InboxClaim, business func(context.Context, pgx.Tx, domain.EventEnvelope) error) error {
	if i.completeErr != nil {
		return i.completeErr
	}
	i.completed++
	if business != nil {
		return business(ctx, nil, claim.Event)
	}
	return nil
}
func (i *testInbox) Fail(ctx context.Context, claim postgres.InboxClaim, _ error, business func(context.Context, pgx.Tx, domain.EventEnvelope) error) error {
	i.failed++
	if business != nil {
		return business(ctx, nil, claim.Event)
	}
	return nil
}
func (i *testInbox) RetryWith(_ context.Context, _ postgres.InboxClaim, delay time.Duration, _ error, _ func(context.Context, pgx.Tx) error) error {
	i.retried++
	i.retryDelay = delay
	return nil
}
func (i *testInbox) RecordInventoryDisposition(_ context.Context, _ postgres.InboxClaim, reason, detail string) error {
	i.disposition++
	i.dispositionReason = reason
	i.dispositionDetail = detail
	if i.dispositionErr != nil {
		return i.dispositionErr
	}
	return nil
}

func (i *testInbox) setRenewErr(err error) {
	i.mu.Lock()
	i.renewErr = err
	i.mu.Unlock()
}

type testInventory struct {
	items          []domain.InventoryReservationItem
	result         domain.InventoryReservationResult
	err            error
	reserveErr     error
	final          int
	loadCalls      int
	recoveryErr    error
	recoveryFound  bool
	recoveryResult domain.InventoryReservationResult
	loadStarted    chan struct{}
	loadRelease    <-chan struct{}
}

func (i *testInventory) LoadPricingCompleted(ctx context.Context, _ string, _ string, _ string, _ int64) ([]domain.InventoryReservationItem, error) {
	i.loadCalls++
	if i.err != nil {
		return nil, i.err
	}
	if i.loadStarted != nil {
		select {
		case i.loadStarted <- struct{}{}:
		default:
		}
	}
	if i.loadRelease != nil {
		select {
		case <-i.loadRelease:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return i.items, nil
}
func (i *testInventory) Reserve(context.Context, string, string, []domain.InventoryReservationItem) (domain.InventoryReservationResult, error) {
	return i.result, i.reserveErr
}
func (i *testInventory) ReservePricingCompleted(context.Context, string, string, string, string, int64, []domain.InventoryReservationItem) (domain.InventoryReservationResult, error) {
	return i.result, i.reserveErr
}
func (i *testInventory) GetReservationResult(context.Context, string, string, string, string, int64) (domain.InventoryReservationResult, bool, error) {
	return i.recoveryResult, i.recoveryFound, i.recoveryErr
}
func (i *testInventory) FinalizeSuccessTx(context.Context, pgx.Tx, postgres.InboxClaim, string) error {
	i.final++
	return nil
}
func (i *testInventory) FinalizeFailureTx(context.Context, pgx.Tx, postgres.InboxClaim, string) error {
	i.final++
	return nil
}

func inventoryWorkerFixture(t *testing.T) (*Worker, *testInbox, *testInventory, postgres.InboxClaim) {
	t.Helper()
	data, _ := json.Marshal(domain.PricingCompletedData{
		OrderID:         "11111111-1111-4111-8111-111111111111",
		PricingResultID: "22222222-2222-4222-8222-222222222222",
		Currency:        "INR",
		TotalPaise:      2500,
	})
	event := domain.EventEnvelope{
		ID:            "33333333-3333-4333-8333-333333333333",
		Type:          domain.EventPricingCompleted,
		SchemaVersion: 1,
		OccurredAt:    time.Now().UTC(),
		CorrelationID: "44444444-4444-4444-8444-444444444444",
		Aggregate: domain.EventAggregate{
			Type: "order", ID: "11111111-1111-4111-8111-111111111111", Version: 3,
		},
		Data: data,
	}
	claim := postgres.InboxClaim{
		ConsumerName: "orderflow-inventory-v1",
		MessageID:    event.ID,
		ClaimToken:   "55555555-5555-4555-8555-555555555555",
		Event:        event,
	}
	inbox := &testInbox{}
	inventory := &testInventory{
		items: []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-1", Quantity: 2}},
		result: domain.InventoryReservationResult{
			OperationID: event.ID,
			OrderID:     event.Aggregate.ID,
			Outcome:     domain.InventoryOutcomeSucceeded,
		},
	}
	cfg := config.InventoryWorkerConfig{
		ConsumerGroup: "orderflow-inventory-v1", InboxConsumer: "orderflow-inventory-v1",
		ScannerInterval: time.Millisecond, Concurrency: 1, ClaimBatchSize: 1,
		DatabaseQueryTimeout: time.Millisecond, LeaseDuration: 100 * time.Millisecond,
		LeaseRenewal: 10 * time.Millisecond, RetryBaseDelay: time.Millisecond,
		RetryMaximumDelay: time.Second, ShutdownGrace: time.Second,
	}
	worker, err := New(inbox, inventory, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return worker, inbox, inventory, claim
}

func TestProcessClaimSuccessAndFailure(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		worker, inbox, inventory, claim := inventoryWorkerFixture(t)
		if err := worker.ProcessClaim(context.Background(), claim); err != nil {
			t.Fatal(err)
		}
		if inbox.completed != 1 || inbox.failed != 0 || inventory.final != 1 {
			t.Fatalf("unexpected success: completed=%d failed=%d final=%d", inbox.completed, inbox.failed, inventory.final)
		}
	})
	t.Run("insufficient", func(t *testing.T) {
		worker, inbox, inventory, claim := inventoryWorkerFixture(t)
		inventory.result.Outcome = domain.InventoryOutcomeInsufficientStock
		inventory.result.FailureCode = domain.InventoryFailureInsufficientStock
		if err := worker.ProcessClaim(context.Background(), claim); err != nil {
			t.Fatal(err)
		}
		if inbox.failed != 1 || inbox.completed != 0 || inventory.final != 1 {
			t.Fatalf("unexpected insufficient handling: completed=%d failed=%d final=%d", inbox.completed, inbox.failed, inventory.final)
		}
	})
}

func TestProcessClaimRejectsWrongEventAndConflict(t *testing.T) {
	worker, inbox, _, claim := inventoryWorkerFixture(t)
	claim.Event.Type = "order.created"
	if err := worker.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatalf("unsupported event disposition failed: %v", err)
	}
	if inbox.disposition != 1 || inbox.dispositionReason != postgres.DispositionInvalidPricingCompleted {
		t.Fatalf("unsupported event was not quarantined: disposition=%d reason=%q", inbox.disposition, inbox.dispositionReason)
	}

	worker, inbox, inventory, claim := inventoryWorkerFixture(t)
	inventory.err = postgres.ErrInventoryPricingConflict
	if err := worker.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatalf("permanent pricing conflict quarantine: %v", err)
	}
	if inbox.disposition != 1 {
		t.Fatalf("permanent conflict disposition count=%d", inbox.disposition)
	}

	worker, inbox, inventory, claim = inventoryWorkerFixture(t)
	inventory.reserveErr = postgres.ErrInventoryAttemptInProgress
	if err := worker.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if inbox.retried != 1 {
		t.Fatalf("in-progress reservation was not retried: retried=%d", inbox.retried)
	}
}

func TestRetryDelayUsesPersistedClaimAttempt(t *testing.T) {
	worker, inbox, inventory, claim := inventoryWorkerFixture(t)
	worker.cfg.RetryBaseDelay = time.Millisecond
	worker.cfg.RetryMaximumDelay = time.Second
	inventory.reserveErr = postgres.ErrInventoryAttemptInProgress

	for _, attempt := range []int{1, 2, 3} {
		claim.Attempt = attempt
		inbox.retryDelay = 0
		if err := worker.processPricingCompleted(context.Background(), claim, func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		want := time.Millisecond * time.Duration(1<<uint(attempt-1))
		if inbox.retryDelay != want {
			t.Fatalf("claim attempt %d retry delay=%s, want %s", attempt, inbox.retryDelay, want)
		}
	}
}

func TestProcessClaimRejectsInvalidSchemaAndAggregate(t *testing.T) {
	worker, inbox, _, claim := inventoryWorkerFixture(t)
	claim.Event.SchemaVersion = 2
	if err := worker.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatalf("schema version 2 was not durably quarantined: %v", err)
	}
	if inbox.disposition != 1 {
		t.Fatalf("schema version 2 disposition count=%d", inbox.disposition)
	}

	worker, inbox, _, claim = inventoryWorkerFixture(t)
	claim.Event.Aggregate.Version = 4
	if err := worker.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatalf("aggregate version 4 was not durably quarantined: %v", err)
	}
	if inbox.disposition != 1 {
		t.Fatalf("aggregate version 4 disposition count=%d", inbox.disposition)
	}
}

func TestLeaseRenewalFailurePreventsFinalization(t *testing.T) {
	worker, inbox, inventory, claim := inventoryWorkerFixture(t)
	worker.cfg.LeaseRenewal = 10 * time.Millisecond
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	renewed := make(chan struct{}, 1)
	inbox.renewNotify = renewed
	inventory.loadStarted = started
	inventory.loadRelease = release
	done := make(chan error, 1)
	go func() { done <- worker.ProcessClaim(context.Background(), claim) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("inventory processing did not start")
	}
	inbox.setRenewErr(postgres.ErrClaimLost)
	select {
	case <-renewed:
	case <-time.After(time.Second):
		t.Fatal("lease renewal did not run")
	}
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, postgres.ErrClaimLost) {
			t.Fatalf("lease renewal failure error=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not finish after lease renewal failure")
	}
	if inbox.completed != 0 || inbox.failed != 0 || inventory.final != 0 {
		t.Fatal("terminal operation proceeded after lease renewal failure")
	}
}

func TestStaleClaimCannotFinalize(t *testing.T) {
	worker, inbox, inventory, claim := inventoryWorkerFixture(t)
	inbox.completeErr = postgres.ErrClaimLost
	if err := worker.ProcessClaim(context.Background(), claim); !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("stale completion error=%v", err)
	}
	if inbox.completed != 0 || inventory.final != 0 {
		t.Fatal("stale claim finalized inventory work")
	}
}

func TestMalformedPricingPayloadIsDurablyQuarantined(t *testing.T) {
	tests := []struct {
		name string
		data json.RawMessage
	}{
		{name: "malformed JSON", data: json.RawMessage(`{`)},
		{name: "unsupported currency", data: json.RawMessage(`{"order_id":"11111111-1111-4111-8111-111111111111","pricing_result_id":"22222222-2222-4222-8222-222222222222","currency":"USD","total_paise":2500}`)},
		{name: "missing result", data: json.RawMessage(`{"order_id":"11111111-1111-4111-8111-111111111111","currency":"INR","total_paise":2500}`)},
		{name: "zero total", data: json.RawMessage(`{"order_id":"11111111-1111-4111-8111-111111111111","pricing_result_id":"22222222-2222-4222-8222-222222222222","currency":"INR","total_paise":0}`)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			worker, inbox, _, claim := inventoryWorkerFixture(t)
			claim.Event.Data = test.data
			if err := worker.ProcessClaim(context.Background(), claim); err != nil {
				t.Fatalf("malformed payload disposition failed: %v", err)
			}
			if inbox.disposition != 1 || inbox.dispositionReason != postgres.DispositionInvalidPricingCompleted {
				t.Fatalf("malformed payload disposition: count=%d reason=%q", inbox.disposition, inbox.dispositionReason)
			}
		})
	}
}

func TestTransientRepositoryErrorIsReturnedWithoutQuarantine(t *testing.T) {
	worker, inbox, inventory, claim := inventoryWorkerFixture(t)
	transient := errors.New("database unavailable")
	inventory.err = transient
	err := worker.ProcessClaim(context.Background(), claim)
	if !errors.Is(err, transient) {
		t.Fatalf("transient repository error=%v", err)
	}
	if inbox.disposition != 0 {
		t.Fatalf("transient repository error was quarantined: %d", inbox.disposition)
	}
}

func TestPricingValidationConflictIsQuarantined(t *testing.T) {
	worker, inbox, inventory, claim := inventoryWorkerFixture(t)
	inventory.err = postgres.ErrInventoryPricingConflict
	if err := worker.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if inbox.disposition != 1 || inbox.dispositionReason != postgres.DispositionInvalidPricingCompleted {
		t.Fatalf("pricing conflict was not quarantined: count=%d reason=%q", inbox.disposition, inbox.dispositionReason)
	}
}

func TestErrNotFoundFromPricingValidationIsQuarantined(t *testing.T) {
	worker, inbox, inventory, claim := inventoryWorkerFixture(t)
	inventory.err = postgres.ErrNotFound
	err := worker.ProcessClaim(context.Background(), claim)
	if err != nil {
		t.Fatalf("missing pricing context disposition failed: %v", err)
	}
	if inbox.disposition != 1 {
		t.Fatalf("missing pricing context disposition count=%d", inbox.disposition)
	}
}

func TestErrNotFoundFromRecoveryLookupIsNotQuarantined(t *testing.T) {
	worker, inbox, inventory, claim := inventoryWorkerFixture(t)
	inventory.recoveryErr = postgres.ErrNotFound
	err := worker.ProcessClaim(context.Background(), claim)
	if !errors.Is(err, postgres.ErrNotFound) {
		t.Fatalf("recovery lookup ErrNotFound error=%v", err)
	}
	if inbox.disposition != 0 {
		t.Fatalf("recovery lookup ErrNotFound was quarantined: %d", inbox.disposition)
	}
}

func TestAbsentRecoveredReservationIsNormal(t *testing.T) {
	worker, inbox, inventory, claim := inventoryWorkerFixture(t)
	inventory.recoveryFound = false
	inventory.recoveryErr = nil
	if err := worker.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if inventory.loadCalls != 1 {
		t.Fatalf("normal absent recovery did not continue to pricing validation: load calls=%d", inventory.loadCalls)
	}
	if inbox.retried != 0 {
		t.Fatalf("absent reservation was incorrectly retried: %d", inbox.retried)
	}
}

func TestInconsistentClaimIdentityIsNotQuarantined(t *testing.T) {
	worker, inbox, _, claim := inventoryWorkerFixture(t)
	claim.ClaimToken = ""
	if err := worker.ProcessClaim(context.Background(), claim); err == nil {
		t.Fatal("inconsistent claim was accepted")
	}
	if inbox.disposition != 0 {
		t.Fatalf("inconsistent claim identity was quarantined: %d", inbox.disposition)
	}
}

func TestLeaseRenewalFailurePreventsDisposition(t *testing.T) {
	worker, inbox, _, claim := inventoryWorkerFixture(t)
	claim.Event.SchemaVersion = 2
	err := worker.quarantineInvalid(context.Background(), claim, func() error {
		return postgres.ErrClaimLost
	}, "invalid pricing.completed event")
	if !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("lease renewal failure error=%v", err)
	}
	if inbox.disposition != 0 {
		t.Fatalf("disposition proceeded after lease renewal failure: %d", inbox.disposition)
	}
}

func TestLeaseRenewalFailureBeforeDispositionThroughProcessClaim(t *testing.T) {
	worker, inbox, _, claim := inventoryWorkerFixture(t)
	worker.cfg.LeaseRenewal = 10 * time.Millisecond
	inbox.renewErr = postgres.ErrClaimLost
	inbox.renewNotify = make(chan struct{}, 1)
	inbox.renewBlock = make(chan struct{})
	claim.Event.SchemaVersion = 2

	done := make(chan error, 1)
	go func() { done <- worker.ProcessClaim(context.Background(), claim) }()
	select {
	case <-inbox.renewNotify:
	case <-time.After(time.Second):
		t.Fatal("lease heartbeat did not start")
	}
	close(inbox.renewBlock)
	select {
	case err := <-done:
		if !errors.Is(err, postgres.ErrClaimLost) {
			t.Fatalf("lease renewal failure error=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not finish after heartbeat failure")
	}
	if inbox.disposition != 0 {
		t.Fatalf("disposition proceeded after real heartbeat failure: %d", inbox.disposition)
	}
}

func TestDispositionClaimLostLeavesInboxRecoverable(t *testing.T) {
	worker, inbox, _, claim := inventoryWorkerFixture(t)
	claim.Event.Type = "order.created"
	inbox.dispositionErr = postgres.ErrClaimLost
	err := worker.ProcessClaim(context.Background(), claim)
	if !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("stale disposition error=%v", err)
	}
}
