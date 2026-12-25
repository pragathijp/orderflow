package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/eventcontract"
)

const DispositionUnsupportedCurrency = "unsupported_currency"

var (
	ErrInvalidDisposition  = errors.New("inbox disposition is not supported")
	ErrDispositionConflict = errors.New("inbox event already has a different disposition")
)

const DispositionInvalidPricingCompleted = "invalid_pricing_completed"

func (i *Inbox) RecordInventoryDisposition(ctx context.Context, claim InboxClaim, reason, detail string) error {
	if reason != DispositionInvalidPricingCompleted || strings.TrimSpace(detail) == "" || len(detail) > 1000 {
		return ErrInvalidDisposition
	}
	ctx, cancel := boundedContext(ctx, i.queryTimeout)
	defer cancel()
	tx, err := i.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin inventory inbox disposition transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := verifyClaimTx(ctx, tx, claim); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO consumer_dispositions(consumer_name,message_id,reason,observed_currency,detail)
		VALUES($1,$2,$3,'INR',$4)
		ON CONFLICT(consumer_name,message_id) DO NOTHING`,
		claim.ConsumerName, claim.MessageID, reason, detail)
	if err != nil {
		return fmt.Errorf("insert inventory inbox disposition: %w", err)
	}
	if tag.RowsAffected() == 0 {
		var existingReason, existingCurrency, existingDetail string
		if err := tx.QueryRow(ctx, `
			SELECT reason,observed_currency,detail
			FROM consumer_dispositions
			WHERE consumer_name=$1 AND message_id=$2 FOR UPDATE`,
			claim.ConsumerName, claim.MessageID).
			Scan(&existingReason, &existingCurrency, &existingDetail); err != nil {
			return fmt.Errorf("read duplicate inventory inbox disposition: %w", err)
		}
		if existingReason != reason || existingCurrency != "INR" || existingDetail != detail {
			return ErrDispositionConflict
		}
	}
	tag, err = tx.Exec(ctx, `
		UPDATE processed_messages
		SET status='QUARANTINED',completed_at=now(),updated_at=now(),
		    claim_token=NULL,lease_expires_at=NULL,next_attempt_at=NULL,
		    last_error=$4
		WHERE consumer_name=$1 AND message_id=$2 AND claim_token=$3
		  AND status='PROCESSING' AND lease_expires_at>now()`,
		claim.ConsumerName, claim.MessageID, claim.ClaimToken,
		reason+": INR")
	if err != nil {
		return fmt.Errorf("quarantine inventory inbox event: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrClaimLost
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit inventory inbox disposition: %w", err)
	}
	slog.Warn("inventory inbox event moved to durable disposition",
		"consumer", claim.ConsumerName,
		"event_id", claim.Event.ID,
		"aggregate_id", claim.Event.Aggregate.ID,
		"reason", reason)
	return nil
}

// RecordDisposition atomically records an operator-visible terminal reason and
// moves a currently leased inbox row to QUARANTINED. The inbox payload and its
// original Kafka-byte hash remain in processed_messages and are referenced by
// the disposition's composite foreign key.
func (i *Inbox) RecordDisposition(ctx context.Context, claim InboxClaim, reason, currency, detail string) error {
	if reason != DispositionUnsupportedCurrency || !validUnsupportedCurrency(currency) || strings.TrimSpace(detail) == "" || len(detail) > 1000 {
		return ErrInvalidDisposition
	}
	ctx, cancel := boundedContext(ctx, i.queryTimeout)
	defer cancel()
	tx, err := i.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin inbox disposition transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := verifyClaimTx(ctx, tx, claim); err != nil {
		return err
	}
	var payload string
	var storedType, aggregateType, aggregateID string
	var aggregateVersion int64
	err = tx.QueryRow(ctx, `SELECT payload::text,event_type,aggregate_type,aggregate_id::text,aggregate_version
		FROM processed_messages WHERE consumer_name=$1 AND message_id=$2 FOR UPDATE`, claim.ConsumerName, claim.MessageID).
		Scan(&payload, &storedType, &aggregateType, &aggregateID, &aggregateVersion)
	if err != nil {
		return fmt.Errorf("read inbox event for disposition: %w", err)
	}
	event, err := eventcontract.Unmarshal([]byte(payload))
	if err != nil {
		return fmt.Errorf("validate stored inbox event for disposition: %w", err)
	}
	var order domain.OrderCreatedData
	if event.Type != "order.created" || storedType != event.Type || aggregateType != "order" || event.Aggregate.Type != aggregateType || event.Aggregate.ID != aggregateID || event.Aggregate.Version != aggregateVersion || event.ID != claim.Event.ID || claim.Event.Type != event.Type || claim.Event.Aggregate.Type != aggregateType || claim.Event.Aggregate.ID != aggregateID || claim.Event.Aggregate.Version != aggregateVersion || json.Unmarshal(event.Data, &order) != nil || order.OrderID != aggregateID || order.Currency != currency {
		return ErrInvalidDisposition
	}
	tag, err := tx.Exec(ctx, `INSERT INTO consumer_dispositions(consumer_name,message_id,reason,observed_currency,detail)
		VALUES($1,$2,$3,$4,$5) ON CONFLICT(consumer_name,message_id) DO NOTHING`, claim.ConsumerName, claim.MessageID, reason, currency, detail)
	if err != nil {
		return fmt.Errorf("insert inbox disposition: %w", err)
	}
	if tag.RowsAffected() == 0 {
		var existingReason, existingCurrency, existingDetail string
		if err := tx.QueryRow(ctx, `SELECT reason,observed_currency,detail FROM consumer_dispositions WHERE consumer_name=$1 AND message_id=$2 FOR UPDATE`, claim.ConsumerName, claim.MessageID).
			Scan(&existingReason, &existingCurrency, &existingDetail); err != nil {
			return fmt.Errorf("read duplicate inbox disposition: %w", err)
		}
		if existingReason != reason || existingCurrency != currency || existingDetail != detail {
			return ErrDispositionConflict
		}
	}
	lastError := reason + ": " + currency
	tag, err = tx.Exec(ctx, `UPDATE processed_messages SET status='QUARANTINED',completed_at=now(),updated_at=now(),
		claim_token=NULL,lease_expires_at=NULL,next_attempt_at=NULL,last_error=$4
		WHERE consumer_name=$1 AND message_id=$2 AND claim_token=$3 AND status='PROCESSING' AND lease_expires_at>now()`,
		claim.ConsumerName, claim.MessageID, claim.ClaimToken, lastError)
	if err != nil {
		return fmt.Errorf("quarantine inbox event: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrClaimLost
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit inbox disposition: %w", err)
	}
	slog.Warn("inbox event moved to durable disposition", "consumer", claim.ConsumerName, "event_id", claim.Event.ID, "aggregate_id", claim.Event.Aggregate.ID, "reason", reason, "currency", currency)
	return nil
}

func validUnsupportedCurrency(currency string) bool {
	if len(currency) != 3 || currency == "INR" {
		return false
	}
	for _, r := range currency {
		if r < 'A' || r > 'Z' {
			return false
		}
	}
	return true
}
