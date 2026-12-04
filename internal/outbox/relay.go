package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/pragathijp/orderflow/internal/eventcontract"
	"github.com/pragathijp/orderflow/internal/platform/kafka"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
)

type Store interface {
	ClaimOutbox(context.Context, int, time.Duration) ([]postgres.ClaimedOutboxEvent, error)
	MarkOutboxPublished(context.Context, string, string, time.Time) error
	ReleaseOutboxClaim(context.Context, string, string, error) error
}

type Relay struct {
	store                 Store
	publisher             kafka.Publisher
	topic                 string
	batch                 int
	lease, publishTimeout time.Duration
	logger                *slog.Logger
}

func New(store Store, publisher kafka.Publisher, topic string, batch int, lease, publishTimeout time.Duration, logger *slog.Logger) *Relay {
	if logger == nil {
		logger = slog.Default()
	}
	return &Relay{store: store, publisher: publisher, topic: topic, batch: batch, lease: lease, publishTimeout: publishTimeout, logger: logger}
}

func (r *Relay) RunOnce(ctx context.Context) (int, error) {
	events, err := r.store.ClaimOutbox(ctx, r.batch, r.lease)
	if err != nil {
		return 0, fmt.Errorf("claim outbox events: %w", err)
	}
	r.logger.Info("outbox events claimed", "count", len(events))
	published := 0
	for _, item := range events {
		if ctx.Err() != nil {
			// The claims expire durably; avoid unbounded release calls during shutdown.
			return published, nil
		}
		event, err := eventcontract.Unmarshal(item.Payload)
		if err == nil && (event.ID != item.ID || event.Aggregate.ID != item.AggregateID) {
			err = fmt.Errorf("event id or aggregate id does not match outbox row")
		}
		if err == nil {
			publishCtx, cancel := context.WithTimeout(ctx, r.publishTimeout)
			err = r.publisher.Publish(publishCtx, r.topic, event.Aggregate.ID, item.Payload)
			cancel()
		}
		if err != nil {
			if ctx.Err() != nil {
				return published, nil
			}
			r.logger.Error("outbox publication failed", "event_id", item.ID, "aggregate_id", item.AggregateID, "attempt", item.Attempts, "error", err)
			releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			releaseErr := r.store.ReleaseOutboxClaim(releaseCtx, item.ID, item.ClaimToken, err)
			cancel()
			if releaseErr != nil {
				r.logger.Error("outbox claim release failed", "event_id", item.ID, "error", releaseErr)
			}
			continue
		}
		if err := r.store.MarkOutboxPublished(ctx, item.ID, item.ClaimToken, time.Now().UTC()); err != nil {
			r.logger.Error("outbox acknowledgement persisted unsuccessfully; lease recovery may republish", "event_id", item.ID, "aggregate_id", item.AggregateID, "error", err)
			continue
		}
		published++
		r.logger.Info("outbox event published", "event_id", event.ID, "aggregate_id", event.Aggregate.ID, "correlation_id", event.CorrelationID, "attempt", item.Attempts)
	}
	return published, nil
}

func (r *Relay) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return fmt.Errorf("relay poll interval must be positive")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if _, err := r.RunOnce(ctx); err != nil && ctx.Err() == nil {
			r.logger.Error("outbox poll failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
