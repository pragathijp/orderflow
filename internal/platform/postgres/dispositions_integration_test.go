package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/eventcontract"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
)

func TestPostgresUnsupportedCurrencyDispositionIsDurableAndTerminal(t *testing.T) {
	pool, inbox, claim, raw := newUnsupportedCurrencyClaim(t)
	ctx := context.Background()
	detail := "pricing worker supports INR only; observed currency USD"
	if err := inbox.RecordDisposition(ctx, claim, postgres.DispositionUnsupportedCurrency, "USD", detail); err != nil {
		t.Fatal(err)
	}
	var reason, currency, storedDetail, status, payload string
	var storedHash []byte
	var completed bool
	var claimToken *string
	var lease *time.Time
	err := pool.QueryRow(ctx, `SELECT d.reason,d.observed_currency,d.detail,p.status,p.payload::text,p.payload_hash,
		p.completed_at IS NOT NULL,p.claim_token::text,p.lease_expires_at
		FROM consumer_dispositions d JOIN processed_messages p USING(consumer_name,message_id)
		WHERE d.consumer_name=$1 AND d.message_id=$2`, claim.ConsumerName, claim.MessageID).
		Scan(&reason, &currency, &storedDetail, &status, &payload, &storedHash, &completed, &claimToken, &lease)
	if err != nil {
		t.Fatal(err)
	}
	if reason != postgres.DispositionUnsupportedCurrency || currency != "USD" || storedDetail != detail || status != "QUARANTINED" || !completed || claimToken != nil || lease != nil {
		t.Fatalf("unexpected durable disposition: reason=%s currency=%s detail=%q status=%s completed=%v token=%v lease=%v", reason, currency, storedDetail, status, completed, claimToken, lease)
	}
	hash := sha256.Sum256(raw)
	if string(storedHash) != string(hash[:]) {
		t.Fatal("inbox payload hash changed during disposition")
	}
	var storedEvent domain.EventEnvelope
	if err := json.Unmarshal([]byte(payload), &storedEvent); err != nil || storedEvent.ID != claim.Event.ID || storedEvent.Aggregate.ID != claim.Event.Aggregate.ID {
		t.Fatalf("original inbox event was not retained: event=%#v err=%v", storedEvent, err)
	}
	claims, err := inbox.Claim(ctx, claim.ConsumerName, 1, time.Minute)
	if err != nil || len(claims) != 0 {
		t.Fatalf("quarantined inbox row was reclaimed: claims=%d err=%v", len(claims), err)
	}
	if err := inbox.RecordDisposition(ctx, claim, postgres.DispositionUnsupportedCurrency, "USD", detail); !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("duplicate stale disposition error=%v, want ErrClaimLost", err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM consumer_dispositions WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("duplicate disposition created %d rows, want 1", count)
	}
}

func TestPostgresUnsupportedCurrencyDispositionRollsBackAtomically(t *testing.T) {
	pool, inbox, claim, _ := newUnsupportedCurrencyClaim(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE FUNCTION reject_quarantine_status_update() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.status = 'QUARANTINED' THEN RAISE EXCEPTION 'forced quarantine status failure'; END IF;
			RETURN NEW;
		END $$`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE TRIGGER reject_quarantine_status_update BEFORE UPDATE ON processed_messages FOR EACH ROW EXECUTE FUNCTION reject_quarantine_status_update()`); err != nil {
		t.Fatal(err)
	}
	if err := inbox.RecordDisposition(ctx, claim, postgres.DispositionUnsupportedCurrency, "USD", "unsupported USD order"); err == nil {
		t.Fatal("expected forced terminal status update failure")
	}
	var status string
	var token string
	if err := pool.QueryRow(ctx, `SELECT status,claim_token::text FROM processed_messages WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID).Scan(&status, &token); err != nil {
		t.Fatal(err)
	}
	if status != "PROCESSING" || token != claim.ClaimToken {
		t.Fatalf("inbox change survived failed transaction: status=%s token=%s", status, token)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM consumer_dispositions WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("disposition insert survived failed transaction: count=%d", count)
	}
}

func TestPostgresUnsupportedCurrencyDispositionRejectsStaleClaim(t *testing.T) {
	pool, inbox, claim, _ := newUnsupportedCurrencyClaim(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `UPDATE processed_messages SET lease_expires_at=now()-interval '1 second' WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID); err != nil {
		t.Fatal(err)
	}
	if err := inbox.RecordDisposition(ctx, claim, postgres.DispositionUnsupportedCurrency, "USD", "unsupported USD order"); !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("stale disposition error=%v, want ErrClaimLost", err)
	}
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM processed_messages WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "PROCESSING" {
		t.Fatalf("stale claim changed inbox status to %s", status)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM consumer_dispositions WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("stale claim created %d disposition rows", count)
	}
}

func newUnsupportedCurrencyClaim(t *testing.T) (*pgxpool.Pool, *postgres.Inbox, postgres.InboxClaim, []byte) {
	t.Helper()
	pool, _ := testPostgresStore(t)
	orderID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	eventID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	correlationID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	event := domain.EventEnvelope{
		ID: eventID, Type: "order.created", SchemaVersion: 1, OccurredAt: time.Now().UTC(), CorrelationID: correlationID,
		Aggregate: domain.EventAggregate{Type: "order", ID: orderID, Version: 1},
		Data:      json.RawMessage(`{"order_id":"` + orderID + `","currency":"USD","items":[{"sku":"SKU-USD","quantity":1}]}`),
	}
	raw, err := eventcontract.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	inbox := postgres.NewInbox(pool, 3*time.Second)
	if duplicate, err := inbox.Receive(context.Background(), "pricing-worker-test", raw); err != nil || duplicate {
		t.Fatalf("receive unsupported currency event: duplicate=%v err=%v", duplicate, err)
	}
	claims, err := inbox.Claim(context.Background(), "pricing-worker-test", 1, time.Minute)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claim unsupported currency event: claims=%d err=%v", len(claims), err)
	}
	return pool, inbox, claims[0], raw
}
