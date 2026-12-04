package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/eventcontract"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
)

func TestPostgresOutboxLeaseRecoveryAndDurableInbox(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	request := domain.CreateOrder{Currency: "USD", Items: []domain.CreateOrderItem{{SKU: "SKU-RECOVERY", Quantity: 1}}}
	hash, err := postgres.RequestHash(request)
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := store.AcceptOrder(ctx, "integration-recovery-key", request, hash)
	if err != nil {
		t.Fatal(err)
	}
	first, err := store.ClaimOutbox(ctx, 1, time.Minute)
	if err != nil || len(first) != 1 {
		t.Fatalf("first claim=%d err=%v", len(first), err)
	}
	var outboxID string
	if err := pool.QueryRow(ctx, `SELECT id::text FROM outbox_events WHERE aggregate_id=$1`, accepted.OrderID).Scan(&outboxID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE outbox_events SET claim_expires_at=now()-interval '1 second' WHERE id=$1`, outboxID); err != nil {
		t.Fatal(err)
	}
	second, err := store.ClaimOutbox(ctx, 1, time.Minute)
	if err != nil || len(second) != 1 || first[0].ClaimToken == second[0].ClaimToken {
		t.Fatalf("recovery claim=%#v err=%v", second, err)
	}
	if err := store.MarkOutboxPublished(ctx, outboxID, first[0].ClaimToken, time.Now()); err != postgres.ErrClaimLost {
		t.Fatalf("stale claim mark err=%v, want ErrClaimLost", err)
	}
	event, err := eventcontract.Unmarshal(second[0].Payload)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	inbox := postgres.NewInbox(pool, 3*time.Second)
	const competing = 12
	var wait sync.WaitGroup
	results := make(chan bool, competing)
	errorsCh := make(chan error, competing)
	for n := 0; n < competing; n++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			duplicate, err := inbox.Receive(ctx, "pricing-worker", raw)
			if err != nil {
				errorsCh <- err
				return
			}
			results <- duplicate
		}()
	}
	wait.Wait()
	close(results)
	close(errorsCh)
	for err := range errorsCh {
		t.Fatal(err)
	}
	newRows := 0
	for duplicate := range results {
		if !duplicate {
			newRows++
		}
	}
	if newRows != 1 {
		t.Fatalf("concurrent inbox insertions created %d primary receipts, want 1", newRows)
	}
	claims, err := inbox.Claim(ctx, "pricing-worker", 1, time.Minute)
	if err != nil || len(claims) != 1 {
		t.Fatalf("inbox claims=%d err=%v", len(claims), err)
	}
	if _, err := pool.Exec(ctx, `UPDATE processed_messages SET lease_expires_at=now()-interval '1 second' WHERE consumer_name='pricing-worker' AND message_id=$1`, event.ID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := inbox.Claim(ctx, "pricing-worker", 1, time.Minute)
	if err != nil || len(reclaimed) != 1 {
		t.Fatalf("reclaimed inbox claims=%d err=%v", len(reclaimed), err)
	}
	noOp := func(context.Context, pgx.Tx, domain.EventEnvelope) error { return nil }
	if err := inbox.Complete(ctx, claims[0], noOp); !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("stale inbox completion err=%v, want ErrClaimLost", err)
	}
	forcedFailure := errors.New("forced business transaction failure")
	if err := inbox.Complete(ctx, reclaimed[0], func(context.Context, pgx.Tx, domain.EventEnvelope) error { return forcedFailure }); !errors.Is(err, forcedFailure) {
		t.Fatalf("failed business transaction err=%v, want forced failure", err)
	}
	if err := inbox.Complete(ctx, reclaimed[0], noOp); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM processed_messages WHERE consumer_name='pricing-worker' AND message_id=$1`, event.ID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "COMPLETED" {
		t.Fatalf("inbox status=%q", status)
	}
}
