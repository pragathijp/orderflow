// Package notificationrelay polls notification_outbox, publishes persistent
// messages to RabbitMQ with confirms and mandatory routing, and marks rows
// published only after broker confirmation.
package notificationrelay

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/pragathijp/orderflow/internal/notificationcontract"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
	"github.com/pragathijp/orderflow/internal/platform/rabbitmq"
)

// Store defines the PostgreSQL operations required by the notification relay.
type Store interface {
	ClaimNotificationOutbox(ctx context.Context, limit int, lease time.Duration) ([]postgres.ClaimedNotification, error)
	MarkNotificationPublished(ctx context.Context, id, token string, publishedAt time.Time) error
	ScheduleNotificationRetry(ctx context.Context, id, token string, retryDelay time.Duration, publishErr error) error
}

// Config configures a Relay instance.
type Config struct {
	Exchange       string
	BatchSize      int
	Lease          time.Duration
	PublishTimeout time.Duration
	RetryBaseDelay time.Duration
	RetryMaxDelay  time.Duration
}

// Relay publishes claimed notification outbox intents to RabbitMQ.
type Relay struct {
	store     Store
	publisher rabbitmq.Publisher
	cfg       Config
	logger    *slog.Logger
	jitter    func(max time.Duration) time.Duration
}

// New validates dependencies and creates a notification outbox Relay.
func New(store Store, publisher rabbitmq.Publisher, cfg Config, logger *slog.Logger) (*Relay, error) {
	if store == nil || publisher == nil {
		return nil, errors.New("notification relay requires store and RabbitMQ publisher")
	}
	if cfg.Exchange == "" || cfg.BatchSize < 1 || cfg.Lease <= 0 || cfg.PublishTimeout <= 0 ||
		cfg.RetryBaseDelay <= 0 || cfg.RetryMaxDelay < cfg.RetryBaseDelay {
		return nil, errors.New("notification relay configuration is invalid")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Relay{
		store:     store,
		publisher: publisher,
		cfg:       cfg,
		logger:    logger,
		jitter:    cryptoJitter,
	}, nil
}

// RunOnce claims a bounded batch of eligible notification intents and attempts
// to publish each one sequentially with publisher confirms and mandatory routing.
func (r *Relay) RunOnce(ctx context.Context) (int, error) {
	items, err := r.store.ClaimNotificationOutbox(ctx, r.cfg.BatchSize, r.cfg.Lease)
	if err != nil {
		return 0, fmt.Errorf("claim notification outbox: %w", err)
	}
	if len(items) == 0 {
		return 0, nil
	}
	r.logger.Info("notification outbox intents claimed", "count", len(items))
	published := 0
	for _, item := range items {
		if ctx.Err() != nil {
			// Active leases expire durably; avoid unbounded updates during shutdown.
			return published, nil
		}
		routingKey, err := r.publishItem(ctx, item)
		if err != nil {
			if ctx.Err() != nil {
				return published, nil
			}
			delay := r.retryDelay(item.Attempts)
			r.logger.Error("notification publication failed; scheduling retry",
				"notification_id", item.ID,
				"order_id", item.OrderID,
				"event_id", item.EventID,
				"event_type", item.EventType,
				"notification_type", item.NotificationType,
				"correlation_id", item.CorrelationID,
				"attempt", item.Attempts,
				"retry_delay", delay,
				"error", err,
			)
			retryCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			retryErr := r.store.ScheduleNotificationRetry(retryCtx, item.ID, item.ClaimToken, delay, err)
			cancel()
			if retryErr != nil {
				r.logger.Error("notification retry scheduling failed",
					"notification_id", item.ID,
					"order_id", item.OrderID,
					"error", retryErr,
				)
			}
			continue
		}
		if err := r.store.MarkNotificationPublished(ctx, item.ID, item.ClaimToken, time.Now().UTC()); err != nil {
			r.logger.Error("notification publish mark failed after broker confirmation; lease recovery may republish",
				"notification_id", item.ID,
				"order_id", item.OrderID,
				"event_id", item.EventID,
				"correlation_id", item.CorrelationID,
				"attempt", item.Attempts,
				"error", err,
			)
			continue
		}
		published++
		r.logger.Info("notification outbox intent published",
			"notification_id", item.ID,
			"order_id", item.OrderID,
			"event_id", item.EventID,
			"event_type", item.EventType,
			"notification_type", item.NotificationType,
			"routing_key", routingKey,
			"correlation_id", item.CorrelationID,
			"attempt", item.Attempts,
		)
	}
	return published, nil
}

func (r *Relay) publishItem(ctx context.Context, item postgres.ClaimedNotification) (string, error) {
	msg, err := notificationcontract.Unmarshal(item.Payload)
	if err != nil {
		return "", fmt.Errorf("invalid notification payload: %w", err)
	}
	if msg.NotificationID != item.ID ||
		msg.OrderID != item.OrderID ||
		msg.EventID != item.EventID ||
		msg.EventType != item.EventType ||
		msg.AggregateVersion != item.AggregateVersion ||
		msg.CorrelationID != item.CorrelationID ||
		msg.NotificationType != item.NotificationType ||
		msg.RecipientEmail != item.RecipientEmail {
		return "", errors.New("notification payload does not match outbox row metadata")
	}
	routingKey, err := notificationcontract.RoutingKeyForType(msg.NotificationType)
	if err != nil {
		return "", err
	}
	publishCtx, cancel := context.WithTimeout(ctx, r.cfg.PublishTimeout)
	defer cancel()
	err = r.publisher.Publish(publishCtx, rabbitmq.Message{
		Exchange:      r.cfg.Exchange,
		RoutingKey:    routingKey,
		MessageID:     msg.NotificationID,
		CorrelationID: msg.CorrelationID,
		Type:          msg.NotificationType,
		ContentType:   "application/json",
		Body:          item.Payload,
		Timestamp:     msg.CreatedAt,
		Headers: map[string]any{
			"schema_version":    msg.SchemaVersion,
			"event_id":          msg.EventID,
			"event_type":        msg.EventType,
			"order_id":          msg.OrderID,
			"aggregate_version": msg.AggregateVersion,
		},
	})
	if err != nil {
		return routingKey, err
	}
	return routingKey, nil
}

// Run polls the notification outbox at interval until ctx is canceled.
func (r *Relay) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return errors.New("notification relay poll interval must be positive")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if _, err := r.RunOnce(ctx); err != nil && ctx.Err() == nil {
			r.logger.Error("notification outbox poll failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (r *Relay) retryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := r.cfg.RetryBaseDelay
	for i := 1; i < attempt && delay < r.cfg.RetryMaxDelay; i++ {
		if delay > r.cfg.RetryMaxDelay/2 {
			delay = r.cfg.RetryMaxDelay
			break
		}
		delay *= 2
	}
	maxJitter := delay / 4
	if maxJitter <= 0 || r.jitter == nil {
		return delay
	}
	extra := r.jitter(maxJitter)
	if extra < 0 {
		return delay
	}
	if delay+extra > r.cfg.RetryMaxDelay {
		return r.cfg.RetryMaxDelay
	}
	return delay + extra
}

func cryptoJitter(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0
	}
	return time.Duration(binary.LittleEndian.Uint64(buf[:]) % uint64(max))
}
