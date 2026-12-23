package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/eventcontract"
)

var (
	ErrClaimLost     = errors.New("processing claim is no longer owned")
	ErrInboxConflict = errors.New("event id was received with different payload bytes")
)

type inboxConflictMarker interface {
	InboxConflict() bool
}

type inboxConflict struct{}

func (inboxConflict) Error() string        { return ErrInboxConflict.Error() }
func (inboxConflict) InboxConflict() bool  { return true }
func (inboxConflict) Is(target error) bool { return target == ErrInboxConflict }

var errInboxConflictMarker error = inboxConflict{}

type ClaimedOutboxEvent struct {
	ID, ClaimToken, AggregateID string
	Payload                     []byte
	Attempts                    int
}

type InboxClaim struct {
	ConsumerName string
	MessageID    string
	ClaimToken   string
	LeaseExpires time.Time
	Attempt      int
	Event        domain.EventEnvelope
}

type Inbox struct {
	pool         *pgxpool.Pool
	queryTimeout time.Duration
}

func NewInbox(pool *pgxpool.Pool, queryTimeout time.Duration) *Inbox {
	return &Inbox{pool: pool, queryTimeout: queryTimeout}
}

// ClaimOutbox holds row locks only while setting durable leases, never during Kafka I/O.
func (s *Store) ClaimOutbox(ctx context.Context, limit int, lease time.Duration) ([]ClaimedOutboxEvent, error) {
	ctx, cancel := boundedContext(ctx, s.queryTimeout)
	defer cancel()
	if limit < 1 || lease <= 0 {
		return nil, errors.New("outbox claim limit and lease must be positive")
	}
	token, err := domain.NewID()
	if err != nil {
		return nil, err
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("begin outbox claim: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	rows, err := tx.Query(ctx, `
		WITH candidates AS (
			SELECT e.id FROM outbox_events e
			WHERE e.published_at IS NULL
			  AND (e.claim_expires_at IS NULL OR e.claim_expires_at <= now())
			  AND NOT EXISTS (
				SELECT 1 FROM outbox_events prior
				WHERE prior.aggregate_type = e.aggregate_type
				  AND prior.aggregate_id = e.aggregate_id
				  AND prior.published_at IS NULL
			  AND (prior.aggregate_version, prior.created_at, prior.id) < (e.aggregate_version, e.created_at, e.id))
			ORDER BY e.created_at, e.id
			LIMIT $1 FOR UPDATE OF e SKIP LOCKED
		)
		UPDATE outbox_events e SET claim_token = $2, claim_expires_at = now() + $3::bigint * interval '1 microsecond',
			publish_attempts = publish_attempts + 1
		FROM candidates c WHERE e.id = c.id
		RETURNING e.id::text, e.aggregate_id::text, e.payload::text, e.publish_attempts`,
		limit, token, durationMicroseconds(lease))
	if err != nil {
		return nil, fmt.Errorf("claim outbox events: %w", err)
	}
	defer rows.Close()
	var events []ClaimedOutboxEvent
	for rows.Next() {
		var event ClaimedOutboxEvent
		event.ClaimToken = token
		var payload string
		if err := rows.Scan(&event.ID, &event.AggregateID, &payload, &event.Attempts); err != nil {
			return nil, err
		}
		event.Payload = []byte(payload)
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit outbox claims: %w", err)
	}
	return events, nil
}

func (s *Store) MarkOutboxPublished(ctx context.Context, id, token string, publishedAt time.Time) error {
	ctx, cancel := boundedContext(ctx, s.queryTimeout)
	defer cancel()
	tag, err := s.pool.Exec(ctx, `UPDATE outbox_events SET published_at=$3, claim_token=NULL, claim_expires_at=NULL, last_error=NULL WHERE id=$1 AND claim_token=$2 AND published_at IS NULL AND claim_expires_at>now()`, id, token, publishedAt.UTC())
	if err != nil {
		return fmt.Errorf("mark outbox event published: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrClaimLost
	}
	return nil
}

func (s *Store) ReleaseOutboxClaim(ctx context.Context, id, token string, publishErr error) error {
	ctx, cancel := boundedContext(ctx, s.queryTimeout)
	defer cancel()
	message := "publish failed"
	if publishErr != nil {
		message = publishErr.Error()
	}
	if len(message) > 1000 {
		message = message[:1000]
	}
	tag, err := s.pool.Exec(ctx, `UPDATE outbox_events SET claim_token=NULL, claim_expires_at=NULL, last_error=$3 WHERE id=$1 AND claim_token=$2 AND published_at IS NULL`, id, token, message)
	if err != nil {
		return fmt.Errorf("release outbox claim: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrClaimLost
	}
	return nil
}

// Receive durably stores an event before a Kafka offset can be committed.
func (i *Inbox) Receive(ctx context.Context, consumer string, raw []byte) (bool, error) {
	ctx, cancel := boundedContext(ctx, i.queryTimeout)
	defer cancel()
	if strings.TrimSpace(consumer) == "" {
		return false, errors.New("consumer name is required")
	}
	event, err := eventcontract.Unmarshal(raw)
	if err != nil {
		return false, err
	}
	hash := sha256.Sum256(raw)
	payload, err := json.Marshal(event)
	if err != nil {
		return false, err
	}
	tx, err := i.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, fmt.Errorf("begin inbox receipt: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	tag, err := tx.Exec(ctx, `INSERT INTO processed_messages
		(consumer_name,message_id,event_type,schema_version,aggregate_type,aggregate_id,aggregate_version,correlation_id,causation_id,payload,payload_hash,status)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'RECEIVED') ON CONFLICT DO NOTHING`,
		consumer, event.ID, event.Type, event.SchemaVersion, event.Aggregate.Type, event.Aggregate.ID, event.Aggregate.Version, event.CorrelationID, event.CausationID, payload, hash[:])
	if err != nil {
		return false, fmt.Errorf("insert inbox event: %w", err)
	}
	duplicate := tag.RowsAffected() == 0
	if duplicate {
		var existing []byte
		if err := tx.QueryRow(ctx, `SELECT payload_hash FROM processed_messages WHERE consumer_name=$1 AND message_id=$2 FOR UPDATE`, consumer, event.ID).Scan(&existing); err != nil {
			return false, fmt.Errorf("read duplicate inbox event: %w", err)
		}
		if !equalBytes(existing, hash[:]) {
			return false, errInboxConflictMarker
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit inbox receipt: %w", err)
	}
	if duplicate {
		slog.Info("duplicate event received", "consumer", consumer, "event_id", event.ID, "aggregate_id", event.Aggregate.ID, "correlation_id", event.CorrelationID)
	} else {
		slog.Debug("event durably recorded in inbox", "consumer", consumer, "event_id", event.ID, "aggregate_id", event.Aggregate.ID, "correlation_id", event.CorrelationID)
	}
	return duplicate, nil
}

func (i *Inbox) Claim(ctx context.Context, consumer string, limit int, lease time.Duration) ([]InboxClaim, error) {
	ctx, cancel := boundedContext(ctx, i.queryTimeout)
	defer cancel()
	if limit < 1 || lease <= 0 {
		return nil, errors.New("inbox claim limit and lease must be positive")
	}
	token, err := domain.NewID()
	if err != nil {
		return nil, err
	}
	tx, err := i.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	rows, err := tx.Query(ctx, `WITH candidates AS (
		SELECT consumer_name,message_id FROM processed_messages
		WHERE consumer_name=$1 AND (status='RECEIVED' OR (status='RETRY_PENDING' AND (next_attempt_at IS NULL OR next_attempt_at<=now())) OR (status='PROCESSING' AND lease_expires_at<=now()))
		ORDER BY received_at,message_id LIMIT $2 FOR UPDATE SKIP LOCKED
	) UPDATE processed_messages p SET status='PROCESSING',claim_token=$3,lease_expires_at=now()+$4::bigint * interval '1 microsecond',
		attempt_count=attempt_count+1,updated_at=now() FROM candidates c
	WHERE p.consumer_name=c.consumer_name AND p.message_id=c.message_id
		RETURNING p.message_id::text,p.attempt_count,p.lease_expires_at,p.payload::text`, consumer, limit, token, durationMicroseconds(lease))
	if err != nil {
		return nil, fmt.Errorf("claim inbox messages: %w", err)
	}
	defer rows.Close()
	var claims []InboxClaim
	for rows.Next() {
		var claim InboxClaim
		var payload string
		claim.ConsumerName = consumer
		claim.ClaimToken = token
		if err := rows.Scan(&claim.MessageID, &claim.Attempt, &claim.LeaseExpires, &payload); err != nil {
			return nil, err
		}
		claim.LeaseExpires = claim.LeaseExpires.UTC()
		claim.Event, err = eventcontract.Unmarshal([]byte(payload))
		if err != nil {
			return nil, fmt.Errorf("decode claimed inbox event: %w", err)
		}
		claims = append(claims, claim)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return claims, nil
}

// Complete runs only database work in the callback, atomically with inbox completion.
func (i *Inbox) Complete(ctx context.Context, claim InboxClaim, business func(context.Context, pgx.Tx, domain.EventEnvelope) error) error {
	if business == nil {
		return errors.New("completion must provide a transaction callback for the business outcome")
	}
	return i.finish(ctx, claim, "COMPLETED", nil, business)
}

// Fail atomically records a permanent inbox outcome with its database business result.
func (i *Inbox) Fail(ctx context.Context, claim InboxClaim, cause error, business func(context.Context, pgx.Tx, domain.EventEnvelope) error) error {
	if business == nil || cause == nil {
		return errors.New("permanent failure requires a cause and transaction callback for its business outcome")
	}
	if err := i.finish(ctx, claim, "FAILED", cause, business); err != nil {
		return err
	}
	slog.Error("inbox event permanently failed", "consumer", claim.ConsumerName, "event_id", claim.Event.ID, "aggregate_id", claim.Event.Aggregate.ID, "correlation_id", claim.Event.CorrelationID, "attempt", claim.Attempt, "error", cause)
	return nil
}

func (i *Inbox) finish(ctx context.Context, claim InboxClaim, finalState string, cause error, business func(context.Context, pgx.Tx, domain.EventEnvelope) error) error {
	if err := validateClaimIdentity(claim); err != nil {
		return err
	}
	ctx, cancel := boundedContext(ctx, i.queryTimeout)
	defer cancel()
	tx, err := i.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	var status string
	var leaseValid bool
	err = tx.QueryRow(ctx, `SELECT status,lease_expires_at>now() FROM processed_messages WHERE consumer_name=$1 AND message_id=$2 AND claim_token=$3 FOR UPDATE`, claim.ConsumerName, claim.MessageID, claim.ClaimToken).Scan(&status, &leaseValid)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrClaimLost
	}
	if err != nil {
		return err
	}
	if status != "PROCESSING" || !leaseValid {
		return ErrClaimLost
	}
	if business != nil {
		if err := business(ctx, tx, claim.Event); err != nil {
			return err
		}
	}
	message := ""
	if cause != nil {
		message = cause.Error()
	}
	if len(message) > 1000 {
		message = message[:1000]
	}
	tag, err := tx.Exec(ctx, `UPDATE processed_messages SET status=$4,completed_at=now(),updated_at=now(),claim_token=NULL,lease_expires_at=NULL,last_error=NULLIF($5,'') WHERE consumer_name=$1 AND message_id=$2 AND claim_token=$3 AND status='PROCESSING'`, claim.ConsumerName, claim.MessageID, claim.ClaimToken, finalState, message)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrClaimLost
	}
	return tx.Commit(ctx)
}

func (i *Inbox) Retry(ctx context.Context, claim InboxClaim, delay time.Duration, cause error) error {
	return i.RetryWith(ctx, claim, delay, cause, nil)
}

// RetryWith atomically records retry scheduling and optional business bookkeeping.
// The callback runs only after the live claim has been locked and validated.
func (i *Inbox) RetryWith(ctx context.Context, claim InboxClaim, delay time.Duration, cause error, business func(context.Context, pgx.Tx) error) error {
	if delay < 0 {
		return errors.New("retry delay cannot be negative")
	}
	ctx, cancel := boundedContext(ctx, i.queryTimeout)
	defer cancel()
	tx, err := i.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin inbox retry transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := verifyClaimTx(ctx, tx, claim); err != nil {
		return err
	}
	if business != nil {
		if err := business(ctx, tx); err != nil {
			return fmt.Errorf("record retry business state: %w", err)
		}
	}
	message := ""
	if cause != nil {
		message = cause.Error()
	}
	if len(message) > 1000 {
		message = message[:1000]
	}
	tag, err := tx.Exec(ctx, `UPDATE processed_messages SET status='RETRY_PENDING',next_attempt_at=now()+$4::bigint*interval '1 microsecond',last_error=NULLIF($5::text,''),claim_token=NULL,lease_expires_at=NULL,updated_at=now(),completed_at=NULL WHERE consumer_name=$1 AND message_id=$2 AND claim_token=$3 AND status='PROCESSING' AND lease_expires_at>now()`, claim.ConsumerName, claim.MessageID, claim.ClaimToken, durationMicroseconds(delay), message)
	if err != nil {
		return fmt.Errorf("schedule inbox retry: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrClaimLost
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit inbox retry: %w", err)
	}
	slog.Warn("inbox event scheduled for retry", "consumer", claim.ConsumerName, "event_id", claim.Event.ID, "aggregate_id", claim.Event.Aggregate.ID, "correlation_id", claim.Event.CorrelationID, "attempt", claim.Attempt, "retry_delay", delay, "error", cause)
	return nil
}

func verifyClaimTx(ctx context.Context, tx pgx.Tx, claim InboxClaim) error {
	if err := validateClaimIdentity(claim); err != nil {
		return err
	}
	var owned bool
	err := tx.QueryRow(ctx, `SELECT true FROM processed_messages WHERE consumer_name=$1 AND message_id=$2 AND claim_token=$3 AND status='PROCESSING' AND lease_expires_at>now() FOR UPDATE`, claim.ConsumerName, claim.MessageID, claim.ClaimToken).Scan(&owned)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrClaimLost
	}
	if err != nil {
		return err
	}
	return nil
}

func validateClaimIdentity(claim InboxClaim) error {
	if claim.MessageID == "" || claim.Event.ID == "" || claim.MessageID != claim.Event.ID || claim.ConsumerName == "" || claim.ClaimToken == "" {
		return ErrClaimLost
	}
	return nil
}

// Renew extends a still-live processing lease. The fencing token prevents stale workers from renewing reclaimed work.
func (i *Inbox) Renew(ctx context.Context, claim InboxClaim, extension time.Duration) (time.Time, error) {
	if err := validateClaimIdentity(claim); err != nil {
		return time.Time{}, err
	}
	ctx, cancel := boundedContext(ctx, i.queryTimeout)
	defer cancel()
	if extension <= 0 {
		return time.Time{}, errors.New("lease extension must be positive")
	}
	var expires time.Time
	err := i.pool.QueryRow(ctx, `UPDATE processed_messages SET lease_expires_at=now()+$4::bigint*interval '1 microsecond',updated_at=now() WHERE consumer_name=$1 AND message_id=$2 AND claim_token=$3 AND status='PROCESSING' AND lease_expires_at>now() RETURNING lease_expires_at`, claim.ConsumerName, claim.MessageID, claim.ClaimToken, durationMicroseconds(extension)).Scan(&expires)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, ErrClaimLost
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("renew inbox processing lease: %w", err)
	}
	return expires.UTC(), nil
}

func boundedContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return context.WithTimeout(ctx, timeout)
}

func durationMicroseconds(value time.Duration) int64 {
	micros := value.Microseconds()
	if value%time.Microsecond != 0 {
		micros++
	}
	return micros
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	var diff byte
	for index := range a {
		diff |= a[index] ^ b[index]
	}
	return diff == 0
}
