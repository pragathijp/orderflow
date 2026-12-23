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
	request := domain.CreateOrder{Currency: "INR", Items: []domain.CreateOrderItem{{SKU: "SKU-RECOVERY", Quantity: 1}}}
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
	for _, key := range []string{"integration-concurrent-a", "integration-concurrent-b"} {
		hash, err := postgres.RequestHash(request)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.AcceptOrder(ctx, key, request, hash); err != nil {
			t.Fatal(err)
		}
	}
	type claimResult struct {
		events []postgres.ClaimedOutboxEvent
		err    error
	}
	concurrentClaims := make(chan claimResult, 2)
	var claimWait sync.WaitGroup
	for n := 0; n < 2; n++ {
		claimWait.Add(1)
		go func() {
			defer claimWait.Done()
			events, err := store.ClaimOutbox(ctx, 1, time.Minute)
			concurrentClaims <- claimResult{events, err}
		}()
	}
	claimWait.Wait()
	close(concurrentClaims)
	claimedIDs := map[string]bool{}
	for result := range concurrentClaims {
		if result.err != nil || len(result.events) != 1 {
			t.Fatalf("concurrent outbox claim count=%d err=%v", len(result.events), result.err)
		}
		if claimedIDs[result.events[0].ID] {
			t.Fatalf("duplicate concurrent claim for %s", result.events[0].ID)
		}
		claimedIDs[result.events[0].ID] = true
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
	changedBytes := append(append([]byte(nil), raw...), '\n')
	if _, err := inbox.Receive(ctx, "pricing-worker", changedBytes); !errors.Is(err, postgres.ErrInboxConflict) {
		t.Fatalf("different bytes for same event ID err=%v, want ErrInboxConflict", err)
	}
	claims, err := inbox.Claim(ctx, "pricing-worker", 1, time.Minute)
	if err != nil || len(claims) != 1 {
		t.Fatalf("inbox claims=%d err=%v", len(claims), err)
	}
	renewedExpiry, err := inbox.Renew(ctx, claims[0], time.Minute)
	if err != nil || !renewedExpiry.After(claims[0].LeaseExpires) {
		t.Fatalf("renewed expiry=%v err=%v", renewedExpiry, err)
	}
	if err := inbox.Retry(ctx, claims[0], 0, errors.New("transient test failure")); err != nil {
		t.Fatal(err)
	}
	retryClaim, err := inbox.Claim(ctx, "pricing-worker", 1, time.Minute)
	if err != nil || len(retryClaim) != 1 || retryClaim[0].Attempt != 2 {
		t.Fatalf("retry claim=%#v err=%v", retryClaim, err)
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
	if _, err := inbox.Renew(ctx, retryClaim[0], time.Minute); !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("stale inbox renewal err=%v, want ErrClaimLost", err)
	}
	forcedFailure := errors.New("forced business transaction failure")
	if _, err := pool.Exec(ctx, `CREATE TABLE test_business_result (message_id UUID PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if err := inbox.Complete(ctx, reclaimed[0], func(ctx context.Context, tx pgx.Tx, event domain.EventEnvelope) error {
		if _, err := tx.Exec(ctx, `INSERT INTO test_business_result(message_id) VALUES($1)`, event.ID); err != nil {
			return err
		}
		return forcedFailure
	}); !errors.Is(err, forcedFailure) {
		t.Fatalf("failed business transaction err=%v, want forced failure", err)
	}
	var businessRows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM test_business_result WHERE message_id=$1`, event.ID).Scan(&businessRows); err != nil {
		t.Fatal(err)
	}
	if businessRows != 0 {
		t.Fatalf("business result rows=%d after failed inbox transaction, want 0", businessRows)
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

func TestPostgresInboxRejectsInvalidClaimIdentityWithoutMutation(t *testing.T) {
	pool, inbox, _, claim := newPricingClaim(t, "SKU-CLAIM-IDENTITY-OPERATIONS")
	ctx := context.Background()
	invalidClaims := []struct {
		name   string
		change func(*postgres.InboxClaim)
	}{
		{"empty message ID", func(claim *postgres.InboxClaim) { claim.MessageID = "" }},
		{"empty event ID", func(claim *postgres.InboxClaim) { claim.Event.ID = "" }},
		{"mismatched message and event IDs", func(claim *postgres.InboxClaim) { claim.Event.ID = "00000000-0000-0000-0000-000000000001" }},
		{"empty consumer name", func(claim *postgres.InboxClaim) { claim.ConsumerName = "" }},
		{"empty claim token", func(claim *postgres.InboxClaim) { claim.ClaimToken = "" }},
	}
	for _, test := range invalidClaims {
		t.Run(test.name, func(t *testing.T) {
			invalid := claim
			test.change(&invalid)
			var callbackRan bool
			callback := func(context.Context, pgx.Tx, domain.EventEnvelope) error {
				callbackRan = true
				return nil
			}
			if err := inbox.Complete(ctx, invalid, callback); !errors.Is(err, postgres.ErrClaimLost) {
				t.Fatalf("Complete error=%v, want ErrClaimLost", err)
			}
			if callbackRan {
				t.Fatal("Complete business callback ran for invalid claim")
			}
			if err := inbox.Fail(ctx, invalid, errors.New("permanent failure"), callback); !errors.Is(err, postgres.ErrClaimLost) {
				t.Fatalf("Fail error=%v, want ErrClaimLost", err)
			}
			if callbackRan {
				t.Fatal("Fail business callback ran for invalid claim")
			}
			if _, err := inbox.Renew(ctx, invalid, time.Minute); !errors.Is(err, postgres.ErrClaimLost) {
				t.Fatalf("Renew error=%v, want ErrClaimLost", err)
			}

			var status, token string
			var lease time.Time
			if err := pool.QueryRow(ctx, `SELECT status,claim_token::text,lease_expires_at FROM processed_messages WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID).Scan(&status, &token, &lease); err != nil {
				t.Fatal(err)
			}
			if status != "PROCESSING" || token != claim.ClaimToken || !lease.Equal(claim.LeaseExpires) {
				t.Fatalf("invalid claim mutated durable inbox state: status=%s token=%s lease=%s; original token=%s lease=%s", status, token, lease, claim.ClaimToken, claim.LeaseExpires)
			}
		})
	}
}
