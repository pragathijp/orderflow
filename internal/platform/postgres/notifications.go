package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/notificationcontract"
)

// ClaimedNotification represents a notification_outbox row leased to a relay
// instance for publishing to RabbitMQ.
type ClaimedNotification struct {
	ID               string
	OrderID          string
	EventID          string
	EventType        string
	AggregateVersion int64
	CorrelationID    string
	NotificationType string
	RecipientEmail   string
	Payload          []byte
	ClaimToken       string
	LeaseExpires     time.Time
	Attempts         int
}

// InsertNotificationIntentTx inserts a validated notification intent into
// notification_outbox inside the caller's database transaction.
func InsertNotificationIntentTx(ctx context.Context, tx pgx.Tx, msg domain.NotificationMessage) error {
	payload, err := notificationcontract.Marshal(msg)
	if err != nil {
		return fmt.Errorf("encode notification intent: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO notification_outbox (
			id, order_id, event_id, event_type, aggregate_version,
			correlation_id, notification_type, recipient_email, payload,
			status, attempt_count, next_attempt_at, created_at, updated_at
		) VALUES (
			$1, $2, $3, $4, $5,
			$6, $7, $8, $9,
			'PENDING', 0, $10, $10, $10
		)`,
		msg.NotificationID,
		msg.OrderID,
		msg.EventID,
		msg.EventType,
		msg.AggregateVersion,
		msg.CorrelationID,
		msg.NotificationType,
		msg.RecipientEmail,
		payload,
		msg.CreatedAt.UTC(),
	); err != nil {
		return fmt.Errorf("insert notification outbox intent %s: %w", msg.NotificationType, err)
	}
	return nil
}

func insertInventoryNotificationTx(
	ctx context.Context,
	tx pgx.Tx,
	event domain.EventEnvelope,
	recipientEmail string,
	notificationType string,
	templateKey string,
	data any,
) error {
	normalizedEmail, err := notificationcontract.NormalizeAndValidateEmail(recipientEmail)
	if err != nil {
		return fmt.Errorf("invalid persisted notification_email for order %s: %w", event.Aggregate.ID, err)
	}
	if normalizedEmail == "" {
		slog.Debug("skipping notification intent: order has no notification_email",
			"order_id", event.Aggregate.ID,
			"event_id", event.ID,
			"event_type", event.Type,
		)
		return nil
	}
	notificationID, err := domain.DeriveNotificationID(event.Aggregate.ID, event.Aggregate.Version, notificationType)
	if err != nil {
		return err
	}
	encodedData, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("encode %s notification data: %w", notificationType, err)
	}
	msg := domain.NotificationMessage{
		NotificationID:   notificationID,
		OrderID:          event.Aggregate.ID,
		EventID:          event.ID,
		EventType:        event.Type,
		AggregateVersion: event.Aggregate.Version,
		CorrelationID:    event.CorrelationID,
		NotificationType: notificationType,
		SchemaVersion:    notificationcontract.CurrentSchemaVersion,
		TemplateKey:      templateKey,
		TemplateVersion:  1,
		Locale:           domain.NotificationDefaultLocale,
		RecipientEmail:   normalizedEmail,
		CreatedAt:        event.OccurredAt.UTC(),
		Data:             encodedData,
	}
	return InsertNotificationIntentTx(ctx, tx, msg)
}

// ClaimNotificationOutbox leases up to limit eligible notification_outbox rows
// in a short transaction without holding locks during RabbitMQ I/O. It recovers
// expired PUBLISHING leases and preserves per-order aggregate_version ordering.
func (s *Store) ClaimNotificationOutbox(ctx context.Context, limit int, lease time.Duration) ([]ClaimedNotification, error) {
	ctx, cancel := boundedContext(ctx, s.queryTimeout)
	defer cancel()
	if limit < 1 || lease <= 0 {
		return nil, errors.New("notification outbox claim limit and lease must be positive")
	}
	token, err := domain.NewID()
	if err != nil {
		return nil, err
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("begin notification outbox claim: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	rows, err := tx.Query(ctx, `
		WITH candidates AS (
			SELECT n.id
			FROM notification_outbox n
			WHERE (
				(n.status = 'PENDING' AND n.next_attempt_at <= now())
				OR (n.status = 'PUBLISHING' AND n.claim_expires_at <= now())
			)
			AND NOT EXISTS (
				SELECT 1
				FROM notification_outbox prior
				WHERE prior.order_id = n.order_id
				  AND prior.status IN ('PENDING', 'PUBLISHING')
				  AND (prior.aggregate_version, prior.created_at, prior.id) < (n.aggregate_version, n.created_at, n.id)
			)
			ORDER BY n.next_attempt_at, n.created_at, n.id
			LIMIT $1
			FOR UPDATE OF n SKIP LOCKED
		)
		UPDATE notification_outbox n
		SET status = 'PUBLISHING',
		    claim_token = $2,
		    claim_expires_at = now() + $3::bigint * interval '1 microsecond',
		    attempt_count = attempt_count + 1,
		    updated_at = now()
		FROM candidates c
		WHERE n.id = c.id
		RETURNING
			n.id::text,
			n.order_id::text,
			n.event_id::text,
			n.event_type,
			n.aggregate_version,
			n.correlation_id::text,
			n.notification_type,
			n.recipient_email,
			n.payload::text,
			n.claim_expires_at,
			n.attempt_count`,
		limit, token, durationMicroseconds(lease),
	)
	if err != nil {
		return nil, fmt.Errorf("claim notification outbox rows: %w", err)
	}
	defer rows.Close()

	var claims []ClaimedNotification
	for rows.Next() {
		var item ClaimedNotification
		var payload string
		item.ClaimToken = token
		if err := rows.Scan(
			&item.ID,
			&item.OrderID,
			&item.EventID,
			&item.EventType,
			&item.AggregateVersion,
			&item.CorrelationID,
			&item.NotificationType,
			&item.RecipientEmail,
			&payload,
			&item.LeaseExpires,
			&item.Attempts,
		); err != nil {
			return nil, fmt.Errorf("scan claimed notification outbox row: %w", err)
		}
		item.LeaseExpires = item.LeaseExpires.UTC()
		item.Payload = []byte(payload)
		claims = append(claims, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read claimed notification outbox rows: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit notification outbox claims: %w", err)
	}
	return claims, nil
}

// MarkNotificationPublished transitions a still-owned, unexpired PUBLISHING row
// to PUBLISHED after RabbitMQ confirms persistence and routing succeeded.
func (s *Store) MarkNotificationPublished(ctx context.Context, id, token string, publishedAt time.Time) error {
	ctx, cancel := boundedContext(ctx, s.queryTimeout)
	defer cancel()
	tag, err := s.pool.Exec(ctx, `
		UPDATE notification_outbox
		SET status = 'PUBLISHED',
		    published_at = $3,
		    claim_token = NULL,
		    claim_expires_at = NULL,
		    last_error = NULL,
		    updated_at = now()
		WHERE id = $1
		  AND claim_token = $2
		  AND status = 'PUBLISHING'
		  AND claim_expires_at > now()`,
		id, token, publishedAt.UTC(),
	)
	if err != nil {
		return fmt.Errorf("mark notification outbox row published: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrClaimLost
	}
	return nil
}

// ScheduleNotificationRetry releases a still-owned PUBLISHING row back to
// PENDING with a future next_attempt_at and bounded last_error.
func (s *Store) ScheduleNotificationRetry(ctx context.Context, id, token string, retryDelay time.Duration, publishErr error) error {
	if retryDelay < 0 {
		return errors.New("notification retry delay cannot be negative")
	}
	ctx, cancel := boundedContext(ctx, s.queryTimeout)
	defer cancel()
	message := "publish failed"
	if publishErr != nil {
		message = strings.TrimSpace(publishErr.Error())
		if message == "" {
			message = "publish failed"
		}
	}
	if len(message) > 1000 {
		message = message[:1000]
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE notification_outbox
		SET status = 'PENDING',
		    claim_token = NULL,
		    claim_expires_at = NULL,
		    next_attempt_at = now() + $3::bigint * interval '1 microsecond',
		    last_error = $4,
		    updated_at = now()
		WHERE id = $1
		  AND claim_token = $2
		  AND status = 'PUBLISHING'`,
		id, token, durationMicroseconds(retryDelay), message,
	)
	if err != nil {
		return fmt.Errorf("schedule notification outbox retry: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrClaimLost
	}
	return nil
}
