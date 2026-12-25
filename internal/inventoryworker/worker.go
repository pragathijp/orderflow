package inventoryworker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/eventcontract"
	"github.com/pragathijp/orderflow/internal/platform/config"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
)

type Inbox interface {
	Receive(context.Context, string, []byte) (bool, error)
	Claim(context.Context, string, int, time.Duration) ([]postgres.InboxClaim, error)
	Renew(context.Context, postgres.InboxClaim, time.Duration) (time.Time, error)
	Complete(context.Context, postgres.InboxClaim, func(context.Context, pgx.Tx, domain.EventEnvelope) error) error
	Fail(context.Context, postgres.InboxClaim, error, func(context.Context, pgx.Tx, domain.EventEnvelope) error) error
	RetryWith(context.Context, postgres.InboxClaim, time.Duration, error, func(context.Context, pgx.Tx) error) error
	RecordInventoryDisposition(context.Context, postgres.InboxClaim, string, string) error
}

type Inventory interface {
	LoadPricingCompleted(context.Context, string, string, string, int64) ([]domain.InventoryReservationItem, error)
	Reserve(context.Context, string, string, []domain.InventoryReservationItem) (domain.InventoryReservationResult, error)
	ReservePricingCompleted(context.Context, string, string, string, string, int64, []domain.InventoryReservationItem) (domain.InventoryReservationResult, error)
	GetReservationResult(context.Context, string, string, string, string, int64) (domain.InventoryReservationResult, bool, error)
	FinalizeSuccessTx(context.Context, pgx.Tx, postgres.InboxClaim, string) error
	FinalizeFailureTx(context.Context, pgx.Tx, postgres.InboxClaim, string) error
}

type Worker struct {
	inbox     Inbox
	inventory Inventory
	cfg       config.InventoryWorkerConfig
}

func New(inbox Inbox, inventory Inventory, cfg config.InventoryWorkerConfig) (*Worker, error) {
	if inbox == nil || inventory == nil {
		return nil, errors.New("inventory worker requires inbox and inventory repository")
	}
	if strings.TrimSpace(cfg.ConsumerGroup) == "" || strings.TrimSpace(cfg.InboxConsumer) == "" ||
		cfg.Concurrency < 1 || cfg.ClaimBatchSize < 1 || cfg.LeaseDuration <= 0 ||
		cfg.LeaseRenewal <= 0 || cfg.LeaseRenewal >= cfg.LeaseDuration ||
		cfg.DatabaseQueryTimeout <= 0 || cfg.LeaseRenewal > cfg.LeaseDuration/2 ||
		cfg.DatabaseQueryTimeout > cfg.LeaseDuration/2-cfg.LeaseRenewal ||
		cfg.ScannerInterval <= 0 || cfg.RetryBaseDelay <= 0 ||
		cfg.RetryMaximumDelay < cfg.RetryBaseDelay || cfg.ShutdownGrace <= 0 {
		return nil, errors.New("inventory worker configuration is invalid")
	}
	return &Worker{inbox: inbox, inventory: inventory, cfg: cfg}, nil
}

func (w *Worker) Receive(ctx context.Context, _ string, raw []byte) (bool, error) {
	return w.inbox.Receive(ctx, w.cfg.InboxConsumer, raw)
}

func (w *Worker) AcceptEventType(eventType string) bool {
	return eventType == domain.EventPricingCompleted
}

func (w *Worker) Run(ctx context.Context) error {
	ticker := time.NewTicker(w.cfg.ScannerInterval)
	defer ticker.Stop()
	const maximumClaimBackoff = 30 * time.Second
	claimBackoff := min(w.cfg.ScannerInterval, maximumClaimBackoff)
	for {
		if ctx.Err() != nil {
			return nil
		}
		claims, err := w.inbox.Claim(ctx, w.cfg.InboxConsumer, min(w.cfg.ClaimBatchSize, w.cfg.Concurrency), w.cfg.LeaseDuration)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			slog.Error("inventory inbox scan failed; retrying", "consumer", w.cfg.InboxConsumer, "retry_in", claimBackoff, "error", err)
			if !waitContext(ctx, claimBackoff) {
				return nil
			}
			if claimBackoff < maximumClaimBackoff/2 {
				claimBackoff *= 2
			} else {
				claimBackoff = maximumClaimBackoff
			}
			continue
		}
		claimBackoff = min(w.cfg.ScannerInterval, maximumClaimBackoff)
		if len(claims) > 0 {
			w.processBatch(ctx, claims)
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (w *Worker) ProcessClaim(ctx context.Context, claim postgres.InboxClaim) error {
	if claim.MessageID == "" || claim.Event.ID == "" || claim.MessageID != claim.Event.ID ||
		claim.ConsumerName != w.cfg.InboxConsumer || claim.ClaimToken == "" {
		return errors.New("inventory worker received an inconsistent inbox claim")
	}
	if claim.Event.Type != domain.EventPricingCompleted {
		return w.withLease(ctx, claim, func(workCtx context.Context, stopRenewal func() error) error {
			return w.quarantineInvalid(workCtx, claim, stopRenewal, "unsupported inventory event type")
		})
	}
	if err := eventcontract.Validate(claim.Event); err != nil {
		return w.withLease(ctx, claim, func(workCtx context.Context, stopRenewal func() error) error {
			return w.quarantineInvalid(workCtx, claim, stopRenewal, "invalid pricing.completed event")
		})
	}
	if claim.Event.Aggregate.Type != "order" || claim.Event.Aggregate.Version != 3 {
		return w.withLease(ctx, claim, func(workCtx context.Context, stopRenewal func() error) error {
			return w.quarantineInvalid(workCtx, claim, stopRenewal, "pricing.completed has invalid aggregate identity or version")
		})
	}
	return w.withLease(ctx, claim, func(workCtx context.Context, stopRenewal func() error) error {
		return w.processPricingCompleted(workCtx, claim, stopRenewal)
	})
}

func (w *Worker) processPricingCompleted(ctx context.Context, claim postgres.InboxClaim, stopRenewal func() error) error {
	var data domain.PricingCompletedData
	if err := json.Unmarshal(claim.Event.Data, &data); err != nil {
		return w.quarantineInvalid(ctx, claim, stopRenewal, "invalid pricing.completed payload")
	}
	if data.OrderID != claim.Event.Aggregate.ID || data.Currency != "INR" || data.PricingResultID == "" ||
		data.TotalPaise <= 0 {
		return w.quarantineInvalid(ctx, claim, stopRenewal, "invalid pricing.completed payload")
	}

	existing, found, err := w.inventory.GetReservationResult(ctx, claim.Event.ID, data.OrderID, data.PricingResultID, data.Currency, data.TotalPaise)
	if err != nil {
		return fmt.Errorf("load inventory reservation recovery state: %w", err)
	}
	if found {
		if existing.Outcome == "PENDING" {
			if err := stopRenewal(); err != nil {
				return fmt.Errorf("stop inventory lease renewal before retry scheduling: %w", err)
			}
			return w.inbox.RetryWith(ctx, claim, w.retryDelay(claim.Attempt), errors.New("inventory_reservation_in_progress"), nil)
		}
		return w.finalizeRecoveredOutcome(ctx, claim, stopRenewal, existing)
	}

	items, err := w.inventory.LoadPricingCompleted(ctx, data.OrderID, data.PricingResultID, data.Currency, data.TotalPaise)
	if err != nil {
		if errors.Is(err, postgres.ErrNotFound) || isPermanentInventoryConflict(err) {
			if err := stopRenewal(); err != nil {
				return fmt.Errorf("stop inventory lease renewal before quarantine: %w", err)
			}
			if dispositionErr := w.inbox.RecordInventoryDisposition(ctx, claim, postgres.DispositionInvalidPricingCompleted, "pricing.completed conflicts with persisted pricing or order"); dispositionErr != nil {
				return fmt.Errorf("quarantine invalid pricing.completed: %w", dispositionErr)
			}
			return nil
		}
		return fmt.Errorf("load pricing completed inventory data: %w", err)
	}
	result, err := w.inventory.ReservePricingCompleted(ctx, claim.Event.ID, data.OrderID,
		data.PricingResultID, data.Currency, data.TotalPaise, items)
	if err != nil {
		if errors.Is(err, postgres.ErrInventoryAttemptInProgress) {
			if err := stopRenewal(); err != nil {
				return fmt.Errorf("stop inventory lease renewal before retry scheduling: %w", err)
			}
			return w.inbox.RetryWith(ctx, claim, w.retryDelay(claim.Attempt), errors.New("inventory_reservation_in_progress"), nil)
		}
		if errors.Is(err, postgres.ErrNotFound) || isPermanentInventoryConflict(err) {
			if err := stopRenewal(); err != nil {
				return fmt.Errorf("stop inventory lease renewal before quarantine: %w", err)
			}
			if dispositionErr := w.inbox.RecordInventoryDisposition(ctx, claim, postgres.DispositionInvalidPricingCompleted, "inventory reservation conflicts with persisted order or stock"); dispositionErr != nil {
				return fmt.Errorf("quarantine permanent inventory reservation conflict: %w", dispositionErr)
			}
			return nil
		}
		return fmt.Errorf("reserve inventory: %w", err)
	}
	switch result.Outcome {
	case domain.InventoryOutcomeSucceeded:
		return w.finalizeRecoveredOutcome(ctx, claim, stopRenewal, result)
	case domain.InventoryOutcomeInsufficientStock:
		return w.finalizeRecoveredOutcome(ctx, claim, stopRenewal, result)
	default:
		return fmt.Errorf("inventory reservation returned unexpected outcome %q", result.Outcome)
	}
}

func (w *Worker) finalizeRecoveredOutcome(ctx context.Context, claim postgres.InboxClaim, stopRenewal func() error, result domain.InventoryReservationResult) error {
	switch result.Outcome {
	case domain.InventoryOutcomeSucceeded:
		if err := stopRenewal(); err != nil {
			return fmt.Errorf("stop inventory lease renewal before success finalization: %w", err)
		}
		return w.inbox.Complete(ctx, claim, func(txCtx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
			return w.inventory.FinalizeSuccessTx(txCtx, tx, claim, claim.Event.ID)
		})
	case domain.InventoryOutcomeInsufficientStock:
		if err := stopRenewal(); err != nil {
			return fmt.Errorf("stop inventory lease renewal before failure finalization: %w", err)
		}
		cause := errors.New(domain.InventoryFailureInsufficientStock)
		return w.inbox.Fail(ctx, claim, cause, func(txCtx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
			return w.inventory.FinalizeFailureTx(txCtx, tx, claim, claim.Event.ID)
		})
	default:
		return fmt.Errorf("inventory reservation has unexpected recovered outcome %q", result.Outcome)
	}
}

func isPermanentInventoryConflict(err error) bool {
	return errors.Is(err, postgres.ErrInventoryPricingConflict) ||
		errors.Is(err, postgres.ErrInventoryOrderConflict) ||
		errors.Is(err, postgres.ErrInventoryItemConflict) ||
		errors.Is(err, postgres.ErrInventoryOperationConflict) ||
		errors.Is(err, postgres.ErrInventoryStockConflict) ||
		errors.Is(err, postgres.ErrInvalidInventoryReservation)
}

func (w *Worker) quarantineInvalid(ctx context.Context, claim postgres.InboxClaim, stopRenewal func() error, detail string) error {
	if err := stopRenewal(); err != nil {
		return fmt.Errorf("stop inventory lease renewal before quarantine: %w", err)
	}
	if err := w.inbox.RecordInventoryDisposition(ctx, claim, postgres.DispositionInvalidPricingCompleted, detail); err != nil {
		return fmt.Errorf("quarantine invalid inventory event: %w", err)
	}
	return nil
}

func (w *Worker) retryDelay(dispatch int) time.Duration {
	if dispatch < 1 {
		dispatch = 1
	}
	delay := w.cfg.RetryBaseDelay
	for i := 1; i < dispatch && delay < w.cfg.RetryMaximumDelay; i++ {
		if delay > w.cfg.RetryMaximumDelay/2 {
			delay = w.cfg.RetryMaximumDelay
			break
		}
		delay *= 2
	}
	if delay > w.cfg.RetryMaximumDelay {
		delay = w.cfg.RetryMaximumDelay
	}
	return delay
}

func (w *Worker) processBatch(ctx context.Context, claims []postgres.InboxClaim) {
	if ctx.Err() != nil {
		return
	}
	sem := make(chan struct{}, w.cfg.Concurrency)
	var wg sync.WaitGroup
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()
	batchDone := make(chan struct{})
	shutdownWatchDone := make(chan struct{})
	go func() {
		defer close(shutdownWatchDone)
		select {
		case <-batchDone:
			return
		case <-ctx.Done():
		}
		timer := time.NewTimer(w.cfg.ShutdownGrace)
		defer timer.Stop()
		select {
		case <-batchDone:
		case <-timer.C:
			cancelWork()
		}
	}()
claimsLoop:
	for _, claim := range claims {
		if ctx.Err() != nil {
			break claimsLoop
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			break claimsLoop
		}
		if ctx.Err() != nil {
			<-sem
			break claimsLoop
		}
		wg.Add(1)
		go func(claim postgres.InboxClaim) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := w.ProcessClaim(workCtx, claim); err != nil && ctx.Err() == nil {
				slog.Error("inventory inbox claim processing failed", "event_id", claim.Event.ID, "aggregate_id", claim.Event.Aggregate.ID, "error", err)
			}
		}(claim)
	}
	wg.Wait()
	close(batchDone)
	<-shutdownWatchDone
}

func waitContext(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (w *Worker) withLease(ctx context.Context, claim postgres.InboxClaim, process func(context.Context, func() error) error) error {
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	heartbeatCtx, cancelHeartbeat := context.WithCancel(workCtx)
	defer cancelHeartbeat()
	var heartbeatMu sync.Mutex
	var heartbeatErr error
	heartbeatStopped := false
	stop := make(chan struct{})
	var heartbeat sync.WaitGroup
	heartbeatReady := make(chan struct{})
	heartbeat.Add(1)
	go func() {
		defer heartbeat.Done()
		heartbeatMu.Lock()
		_, err := w.inbox.Renew(heartbeatCtx, claim, w.cfg.LeaseDuration)
		if err != nil {
			heartbeatErr = err
			heartbeatMu.Unlock()
			cancel()
			close(heartbeatReady)
			return
		}
		heartbeatMu.Unlock()
		close(heartbeatReady)
		ticker := time.NewTicker(w.cfg.LeaseRenewal)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-heartbeatCtx.Done():
				return
			case <-ticker.C:
				heartbeatMu.Lock()
				if heartbeatStopped {
					heartbeatMu.Unlock()
					return
				}
				_, err := w.inbox.Renew(heartbeatCtx, claim, w.cfg.LeaseDuration)
				if err != nil {
					heartbeatErr = err
					heartbeatMu.Unlock()
					cancel()
					return
				}
				heartbeatMu.Unlock()
			}
		}
	}()
	var stopOnce sync.Once
	stopRenewal := func() error {
		stopOnce.Do(func() {
			heartbeatMu.Lock()
			heartbeatStopped = true
			heartbeatMu.Unlock()
			close(stop)
			cancelHeartbeat()
			heartbeat.Wait()
		})
		heartbeatMu.Lock()
		defer heartbeatMu.Unlock()
		return heartbeatErr
	}
	defer stopRenewal()
	<-heartbeatReady
	heartbeatMu.Lock()
	initialHeartbeatErr := heartbeatErr
	heartbeatMu.Unlock()
	if initialHeartbeatErr != nil {
		return fmt.Errorf("inventory inbox lease renewal failed; claim abandoned: %w", initialHeartbeatErr)
	}
	err := process(workCtx, stopRenewal)
	if heartbeatErr := stopRenewal(); heartbeatErr != nil {
		return fmt.Errorf("inventory inbox lease renewal failed; claim abandoned: %w", heartbeatErr)
	}
	return err
}
