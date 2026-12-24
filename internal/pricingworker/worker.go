// Package pricingworker coordinates durable inbox claims with the pricing API.
package pricingworker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/platform/config"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
	"github.com/pragathijp/orderflow/internal/pricingclient"
	"github.com/pragathijp/orderflow/internal/pricingcontract"
)

type Inbox interface {
	Receive(context.Context, string, []byte) (bool, error)
	Claim(context.Context, string, int, time.Duration) ([]postgres.InboxClaim, error)
	Renew(context.Context, postgres.InboxClaim, time.Duration) (time.Time, error)
	Complete(context.Context, postgres.InboxClaim, func(context.Context, pgx.Tx, domain.EventEnvelope) error) error
	Fail(context.Context, postgres.InboxClaim, error, func(context.Context, pgx.Tx, domain.EventEnvelope) error) error
	RetryWith(context.Context, postgres.InboxClaim, time.Duration, error, func(context.Context, pgx.Tx) error) error
	RecordDisposition(context.Context, postgres.InboxClaim, string, string, string) error
}

type Attempts interface {
	// Ensure must commit the PENDING/version-1 to PRICING/version-2 transition
	// together with the stable attempt before returning to the API dispatch path.
	Ensure(context.Context, postgres.InboxClaim) (postgres.PricingAttempt, error)
	AuthorizeDispatch(context.Context, postgres.InboxClaim, string, int) (int, error)
	StageResponse(context.Context, postgres.InboxClaim, string, pricingcontract.QuoteResponse) error
	StageFailure(context.Context, postgres.InboxClaim, string, string, int) error
	RecordTransientFailureTx(context.Context, pgx.Tx, postgres.InboxClaim, string, string) error
	FinalizeSuccessTx(context.Context, pgx.Tx, postgres.InboxClaim, string) error
	FinalizeFailureTx(context.Context, pgx.Tx, postgres.InboxClaim, string) error
}

type QuoteClient interface {
	Quote(context.Context, pricingcontract.QuoteRequest, string) (pricingcontract.QuoteResponse, error)
}

type Worker struct {
	inbox    Inbox
	attempts Attempts
	client   QuoteClient
	cfg      config.PricingWorkerConfig
}

func New(inbox Inbox, attempts Attempts, client QuoteClient, cfg config.PricingWorkerConfig) (*Worker, error) {
	if inbox == nil || attempts == nil || client == nil {
		return nil, errors.New("pricing worker requires inbox, attempt repository and pricing client")
	}
	if strings.TrimSpace(cfg.ConsumerGroup) == "" || strings.TrimSpace(cfg.InboxConsumer) == "" || cfg.Concurrency < 1 || cfg.ClaimBatchSize < 1 || cfg.LeaseDuration <= 0 || cfg.LeaseRenewal <= 0 || cfg.LeaseRenewal >= cfg.LeaseDuration || cfg.DatabaseQueryTimeout <= 0 || cfg.LeaseRenewal > cfg.LeaseDuration/2 || cfg.DatabaseQueryTimeout > cfg.LeaseDuration/2-cfg.LeaseRenewal || cfg.MaximumDispatches < 1 || cfg.ScannerInterval <= 0 || cfg.RetryBaseDelay <= 0 || cfg.RetryMaximumDelay < cfg.RetryBaseDelay || cfg.ShutdownGrace <= 0 {
		return nil, errors.New("pricing worker configuration is invalid")
	}
	return &Worker{inbox: inbox, attempts: attempts, client: client, cfg: cfg}, nil
}

// Receive adapts the worker to kafka.InboxReceiver. The caller's Kafka group is
// intentionally not used as the inbox identity; this worker has its own identity.
func (w *Worker) Receive(ctx context.Context, _ string, raw []byte) (bool, error) {
	return w.inbox.Receive(ctx, w.cfg.InboxConsumer, raw)
}

// Run independently scans PostgreSQL, so pending work recovers when Kafka is quiet.
// It claims no more than the configured worker concurrency and waits for claimed
// work to finish before issuing another batch.
func (w *Worker) Run(ctx context.Context) error {
	ticker := time.NewTicker(w.cfg.ScannerInterval)
	defer ticker.Stop()
	const maximumClaimBackoff = 30 * time.Second
	claimBackoff := min(w.cfg.ScannerInterval, maximumClaimBackoff)
	for {
		if err := ctx.Err(); err != nil {
			return nil
		}
		claims, err := w.inbox.Claim(ctx, w.cfg.InboxConsumer, min(w.cfg.ClaimBatchSize, w.cfg.Concurrency), w.cfg.LeaseDuration)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			slog.Error("pricing inbox scan failed; retrying", "consumer", w.cfg.InboxConsumer, "retry_in", claimBackoff, "error", err)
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

// ProcessClaim is exported for controlled orchestration and deterministic tests.
func (w *Worker) ProcessClaim(ctx context.Context, claim postgres.InboxClaim) error {
	if claim.MessageID == "" || claim.Event.ID == "" || claim.MessageID != claim.Event.ID || claim.ConsumerName != w.cfg.InboxConsumer || claim.ClaimToken == "" {
		return errors.New("pricing worker received an inconsistent inbox claim")
	}
	switch claim.Event.Type {
	case domain.EventPricingCompleted, domain.EventPricingFailed:
		// These validating lifecycle contracts are irrelevant to pricing. Complete
		// only this worker's inbox row; no business state is changed.
		return w.inbox.Complete(ctx, claim, func(context.Context, pgx.Tx, domain.EventEnvelope) error { return nil })
	case "order.created":
		if claim.Event.Aggregate.Type != "order" || claim.Event.Aggregate.Version != 1 {
			return errors.New("pricing worker requires order.created aggregate version 1")
		}
		return w.withLease(ctx, claim, func(workCtx context.Context, stopRenewal func() error) error {
			return w.processOrder(workCtx, claim, stopRenewal)
		})
	default:
		return fmt.Errorf("unsupported pricing worker event type %q", claim.Event.Type)
	}
}

func (w *Worker) processOrder(ctx context.Context, claim postgres.InboxClaim, stopRenewal func() error) error {
	var data domain.OrderCreatedData
	if err := json.Unmarshal(claim.Event.Data, &data); err != nil {
		return fmt.Errorf("decode order.created data: %w", err)
	}
	// Do not call the API for legacy non-INR records. Ensure currently rejects
	// them before an attempt can be created; see reported design limitation.
	if data.Currency != "INR" {
		detail := "pricing worker supports INR only; observed currency " + data.Currency
		if err := stopRenewal(); err != nil {
			return fmt.Errorf("stop pricing lease renewal before recording disposition: %w", err)
		}
		if err := w.inbox.RecordDisposition(ctx, claim, postgres.DispositionUnsupportedCurrency, data.Currency, detail); err != nil {
			return fmt.Errorf("record unsupported currency disposition: %w", err)
		}
		return nil
	}
	// Ensure commits the pricing-start transition and stable attempt before the
	// worker can authorize or issue an external request.
	attempt, err := w.attempts.Ensure(ctx, claim)
	if err != nil {
		return fmt.Errorf("ensure durable pricing attempt: %w", err)
	}
	switch attempt.Status {
	case "RESPONSE_READY", "FAILURE_READY":
		// Ready outcomes are durable across crashes. Finalize them under the
		// current claim without issuing another external request.
		if attempt.Status == "RESPONSE_READY" {
			return w.finalizeSuccess(ctx, claim, attempt.ID, stopRenewal)
		}
		return w.finalizeFailure(ctx, claim, attempt.ID, attempt.TerminalFailureCode, stopRenewal)
	case "PENDING":
	default:
		return fmt.Errorf("pricing attempt has unexpected status %q", attempt.Status)
	}
	if attempt.RequestAttemptCount >= w.cfg.MaximumDispatches {
		if err := w.attempts.StageFailure(ctx, claim, attempt.ID, postgres.PricingFailureRetriesExhausted, w.cfg.MaximumDispatches); err != nil {
			return err
		}
		return w.finalizeFailure(ctx, claim, attempt.ID, postgres.PricingFailureRetriesExhausted, stopRenewal)
	}
	dispatchCount, err := w.attempts.AuthorizeDispatch(ctx, claim, attempt.ID, w.cfg.MaximumDispatches)
	if err != nil {
		if errors.Is(err, postgres.ErrDispatchLimit) {
			if stageErr := w.attempts.StageFailure(ctx, claim, attempt.ID, postgres.PricingFailureRetriesExhausted, w.cfg.MaximumDispatches); stageErr != nil {
				return stageErr
			}
			return w.finalizeFailure(ctx, claim, attempt.ID, postgres.PricingFailureRetriesExhausted, stopRenewal)
		}
		return fmt.Errorf("authorize pricing API dispatch: %w", err)
	}
	response, callErr := w.client.Quote(ctx, attempt.Request, attempt.IdempotencyKey)
	if ctx.Err() != nil {
		// Outcome is ambiguous after dispatch authorization. Preserve its durable
		// in-flight marker; lease recovery reuses the same attempt and key.
		return ctx.Err()
	}
	if callErr == nil {
		if err := w.attempts.StageResponse(ctx, claim, attempt.ID, response); err != nil {
			return err
		}
		return w.finalizeSuccess(ctx, claim, attempt.ID, stopRenewal)
	}
	var clientErr *pricingclient.ClientError
	if !errors.As(callErr, &clientErr) {
		return fmt.Errorf("pricing API returned an unclassified error: %w", callErr)
	}
	if clientErr.Kind == pricingclient.ErrorPermanentAPI {
		failureCode := postgres.StablePermanentPricingFailure(clientErr.Code)
		if err := w.attempts.StageFailure(ctx, claim, attempt.ID, failureCode, w.cfg.MaximumDispatches); err != nil {
			return err
		}
		return w.finalizeFailure(ctx, claim, attempt.ID, failureCode, stopRenewal)
	}
	if clientErr.Kind != pricingclient.ErrorTransport && clientErr.Kind != pricingclient.ErrorTimeout && clientErr.Kind != pricingclient.ErrorRetryableAPI && clientErr.Kind != pricingclient.ErrorMalformedResponse {
		return fmt.Errorf("pricing API error is not retryable by the worker: %w", callErr)
	}
	if dispatchCount >= w.cfg.MaximumDispatches {
		if err := w.attempts.StageFailure(ctx, claim, attempt.ID, postgres.PricingFailureRetriesExhausted, w.cfg.MaximumDispatches); err != nil {
			return err
		}
		return w.finalizeFailure(ctx, claim, attempt.ID, postgres.PricingFailureRetriesExhausted, stopRenewal)
	}
	errorCode := transientCode(clientErr.Kind)
	delay := w.retryDelay(dispatchCount)
	if err := stopRenewal(); err != nil {
		return fmt.Errorf("stop pricing lease renewal before retry scheduling: %w", err)
	}
	if err := w.inbox.RetryWith(ctx, claim, delay, errors.New(errorCode), func(txCtx context.Context, tx pgx.Tx) error {
		return w.attempts.RecordTransientFailureTx(txCtx, tx, claim, attempt.ID, errorCode)
	}); err != nil {
		return fmt.Errorf("atomically schedule pricing retry: %w", err)
	}
	return nil
}

func (w *Worker) finalizeSuccess(ctx context.Context, claim postgres.InboxClaim, attemptID string, stopRenewal func() error) error {
	if err := stopRenewal(); err != nil {
		return fmt.Errorf("stop pricing lease renewal before success finalization: %w", err)
	}
	return w.inbox.Complete(ctx, claim, func(txCtx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return w.attempts.FinalizeSuccessTx(txCtx, tx, claim, attemptID)
	})
}

func (w *Worker) finalizeFailure(ctx context.Context, claim postgres.InboxClaim, attemptID, failureCode string, stopRenewal func() error) error {
	if !isStableTerminalFailure(failureCode) {
		return fmt.Errorf("pricing attempt has unsupported terminal failure code %q", failureCode)
	}
	if err := stopRenewal(); err != nil {
		return fmt.Errorf("stop pricing lease renewal before failure finalization: %w", err)
	}
	// Keep the failure cause bounded and stable. Inbox.Fail persists it in
	// processed_messages.last_error and logs it after the transaction commits.
	cause := errors.New(failureCode)
	return w.inbox.Fail(ctx, claim, cause, func(txCtx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return w.attempts.FinalizeFailureTx(txCtx, tx, claim, attemptID)
	})
}

func isStableTerminalFailure(code string) bool {
	switch code {
	case postgres.PricingFailureUnknownSKU, postgres.PricingFailureArithmeticOverflow,
		postgres.PricingFailurePermanentAPI, postgres.PricingFailureRetriesExhausted:
		return true
	default:
		return false
	}
}

func transientCode(kind pricingclient.ErrorKind) string {
	switch kind {
	case pricingclient.ErrorTimeout:
		return postgres.PricingTransientTimeout
	case pricingclient.ErrorTransport:
		return postgres.PricingTransientTransport
	default:
		// Includes malformed response protocol failures, using an existing
		// bounded transient code accepted by repository and database constraints.
		return postgres.PricingTransientRetryableResponse
	}
}

func (w *Worker) retryDelay(dispatch int) time.Duration {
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
	// Full jitter, bounded to [base-independent 0, capped exponential delay].
	if delay > 1 {
		delay = time.Duration(rand.Int64N(int64(delay) + 1))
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
				slog.Error("pricing inbox claim processing failed", "event_id", claim.Event.ID, "aggregate_id", claim.Event.Aggregate.ID, "error", err)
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
	heartbeat.Add(1)
	go func() {
		defer heartbeat.Done()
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
	err := process(workCtx, stopRenewal)
	if heartbeatErr := stopRenewal(); heartbeatErr != nil {
		return fmt.Errorf("pricing inbox lease renewal failed; claim abandoned: %w", heartbeatErr)
	}
	return err
}
