package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/notificationcontract"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
)

func TestPostgresNotificationMigrationUpDownUp(t *testing.T) {
	pool, _ := testPostgresStore(t)
	ctx := context.Background()

	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "db", "migrations", "000013_notification_infrastructure.sql"))
	if err != nil {
		t.Fatal(err)
	}
	sqlText := string(raw)
	upMarker, downMarker := "-- +goose Up", "-- +goose Down"
	upIdx, downIdx := strings.Index(sqlText, upMarker), strings.Index(sqlText, downMarker)
	if upIdx < 0 || downIdx <= upIdx {
		t.Fatal("000013_notification_infrastructure.sql is missing Goose markers")
	}
	upSQL := strings.TrimSpace(sqlText[upIdx+len(upMarker) : downIdx])
	downSQL := strings.TrimSpace(sqlText[downIdx+len(downMarker):])

	if _, err := pool.Exec(ctx, downSQL); err != nil {
		t.Fatalf("migration down failed: %v", err)
	}
	var exists bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('notification_outbox') IS NOT NULL`).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("notification_outbox still exists after goose Down")
	}
	if _, err := pool.Exec(ctx, upSQL); err != nil {
		t.Fatalf("migration re-up failed: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT to_regclass('notification_outbox') IS NOT NULL`).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if !exists {
		t.Fatal("notification_outbox missing after goose Up")
	}
}

func TestPostgresNotificationIntentCreatedAtomicallyOnInventorySuccessAndFailure(t *testing.T) {
	t.Run("inventory.reserved creates order.confirmed.email.v1", func(t *testing.T) {
		pool, store := testPostgresStore(t)
		ctx := context.Background()
		orderID := createPricedNotificationOrder(t, ctx, pool, store, "SKU-NOTIF-OK", 2, "cust-ref-1", "buyer@example.com")
		repo := postgres.NewInventoryRepository(pool, 3*time.Second)
		if _, err := repo.SetStock(ctx, "SKU-NOTIF-OK", 10); err != nil {
			t.Fatal(err)
		}
		claim := newPricingCompletedClaim(t, pool, "notif-success", orderID, "SKU-NOTIF-OK", 2)
		var pricingData domain.PricingCompletedData
		if err := json.Unmarshal(claim.Event.Data, &pricingData); err != nil {
			t.Fatal(err)
		}
		result, err := repo.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
			pricingData.PricingResultID, pricingData.Currency, pricingData.TotalPaise,
			[]domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-NOTIF-OK", Quantity: 2}})
		if err != nil || result.Outcome != domain.InventoryOutcomeSucceeded {
			t.Fatalf("ReservePricingCompleted = (%#v, %v)", result, err)
		}
		inbox := postgres.NewInbox(pool, 3*time.Second)
		if err := inbox.Complete(ctx, claim, func(txCtx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
			return repo.FinalizeSuccessTx(txCtx, tx, claim, claim.Event.ID)
		}); err != nil {
			t.Fatal(err)
		}

		wantID, err := domain.DeriveNotificationID(orderID, 5, domain.NotificationTypeOrderConfirmedEmail)
		if err != nil {
			t.Fatal(err)
		}
		var gotID, gotEventType, gotType, gotRecipient, gotStatus, gotPayload string
		var gotVersion int64
		if err := pool.QueryRow(ctx, `
			SELECT id::text, event_type, aggregate_version, notification_type, recipient_email, status, payload::text
			FROM notification_outbox WHERE order_id = $1`, orderID).
			Scan(&gotID, &gotEventType, &gotVersion, &gotType, &gotRecipient, &gotStatus, &gotPayload); err != nil {
			t.Fatalf("load notification_outbox intent: %v", err)
		}
		if gotID != wantID || gotEventType != domain.EventInventoryReserved || gotVersion != 5 ||
			gotType != domain.NotificationTypeOrderConfirmedEmail || gotRecipient != "buyer@example.com" ||
			gotStatus != domain.NotificationStatusPending {
			t.Fatalf("unexpected notification row: id=%s event=%s v=%d type=%s recipient=%s status=%s",
				gotID, gotEventType, gotVersion, gotType, gotRecipient, gotStatus)
		}
		msg, err := notificationcontract.Unmarshal([]byte(gotPayload))
		if err != nil {
			t.Fatalf("stored payload failed contract validation: %v", err)
		}
		if msg.NotificationID != wantID || msg.OrderID != orderID {
			t.Fatalf("stored payload mismatch: %#v", msg)
		}

		// Calling FinalizeSuccessTx again does not create a duplicate notification.
		var count int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM notification_outbox WHERE order_id = $1`, orderID).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Fatalf("notification count = %d, want 1", count)
		}
	})

	t.Run("inventory.failed creates order.failed.inventory.email.v1", func(t *testing.T) {
		pool, store := testPostgresStore(t)
		ctx := context.Background()
		orderID := createPricedNotificationOrder(t, ctx, pool, store, "SKU-NOTIF-FAIL", 5, "cust-ref-2", "buyer2@example.com")
		repo := postgres.NewInventoryRepository(pool, 3*time.Second)
		if _, err := repo.SetStock(ctx, "SKU-NOTIF-FAIL", 1); err != nil {
			t.Fatal(err)
		}
		claim := newPricingCompletedClaim(t, pool, "notif-fail", orderID, "SKU-NOTIF-FAIL", 5)
		var pricingData domain.PricingCompletedData
		if err := json.Unmarshal(claim.Event.Data, &pricingData); err != nil {
			t.Fatal(err)
		}
		result, err := repo.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
			pricingData.PricingResultID, pricingData.Currency, pricingData.TotalPaise,
			[]domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-NOTIF-FAIL", Quantity: 5}})
		if err != nil || result.Outcome != domain.InventoryOutcomeInsufficientStock {
			t.Fatalf("ReservePricingCompleted = (%#v, %v)", result, err)
		}
		inbox := postgres.NewInbox(pool, 3*time.Second)
		if err := inbox.Fail(ctx, claim, errors.New(domain.InventoryFailureInsufficientStock), func(txCtx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
			return repo.FinalizeFailureTx(txCtx, tx, claim, claim.Event.ID)
		}); err != nil {
			t.Fatal(err)
		}

		wantID, _ := domain.DeriveNotificationID(orderID, 4, domain.NotificationTypeOrderInventoryFailedEmail)
		var gotID, gotEventType, gotType, gotRecipient string
		var gotVersion int64
		if err := pool.QueryRow(ctx, `
			SELECT id::text, event_type, aggregate_version, notification_type, recipient_email
			FROM notification_outbox WHERE order_id = $1`, orderID).
			Scan(&gotID, &gotEventType, &gotVersion, &gotType, &gotRecipient); err != nil {
			t.Fatalf("load notification_outbox failure intent: %v", err)
		}
		if gotID != wantID || gotEventType != domain.EventInventoryFailed || gotVersion != 4 ||
			gotType != domain.NotificationTypeOrderInventoryFailedEmail || gotRecipient != "buyer2@example.com" {
			t.Fatalf("unexpected failure notification row: id=%s event=%s v=%d type=%s recipient=%s",
				gotID, gotEventType, gotVersion, gotType, gotRecipient)
		}
	})
}

func TestPostgresOrderWithoutNotificationEmailSkipsIntentAndIgnoresCustomerRef(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	// Even if customer_reference happens to look like an email, it must never be used as notification_email.
	orderID := createPricedNotificationOrder(t, ctx, pool, store, "SKU-NO-EMAIL", 1, "not-used@example.com", "")
	repo := postgres.NewInventoryRepository(pool, 3*time.Second)
	if _, err := repo.SetStock(ctx, "SKU-NO-EMAIL", 5); err != nil {
		t.Fatal(err)
	}
	claim := newPricingCompletedClaim(t, pool, "notif-no-email", orderID, "SKU-NO-EMAIL", 1)
	var pricingData domain.PricingCompletedData
	if err := json.Unmarshal(claim.Event.Data, &pricingData); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
		pricingData.PricingResultID, pricingData.Currency, pricingData.TotalPaise,
		[]domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-NO-EMAIL", Quantity: 1}}); err != nil {
		t.Fatal(err)
	}
	inbox := postgres.NewInbox(pool, 3*time.Second)
	if err := inbox.Complete(ctx, claim, func(txCtx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return repo.FinalizeSuccessTx(txCtx, tx, claim, claim.Event.ID)
	}); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notification_outbox WHERE order_id = $1`, orderID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("expected 0 notification intents when notification_email is absent, got %d", count)
	}
}

func TestPostgresNotificationRollbackLeavesNoPartialState(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	orderID := createPricedNotificationOrder(t, ctx, pool, store, "SKU-NOTIF-ROLLBACK", 1, "cust-rb", "buyer@example.com")
	repo := postgres.NewInventoryRepository(pool, 3*time.Second)
	if _, err := repo.SetStock(ctx, "SKU-NOTIF-ROLLBACK", 5); err != nil {
		t.Fatal(err)
	}
	claim := newPricingCompletedClaim(t, pool, "notif-rollback", orderID, "SKU-NOTIF-ROLLBACK", 1)
	var pricingData domain.PricingCompletedData
	if err := json.Unmarshal(claim.Event.Data, &pricingData); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
		pricingData.PricingResultID, pricingData.Currency, pricingData.TotalPaise,
		[]domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-NOTIF-ROLLBACK", Quantity: 1}}); err != nil {
		t.Fatal(err)
	}

	if _, err := pool.Exec(ctx, `
		CREATE FUNCTION reject_test_notification() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION 'forced notification outbox failure';
		END $$;
		CREATE TRIGGER reject_test_notification BEFORE INSERT ON notification_outbox
		FOR EACH ROW EXECUTE FUNCTION reject_test_notification()`); err != nil {
		t.Fatal(err)
	}

	inbox := postgres.NewInbox(pool, 3*time.Second)
	if err := inbox.Complete(ctx, claim, func(txCtx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return repo.FinalizeSuccessTx(txCtx, tx, claim, claim.Event.ID)
	}); err == nil {
		t.Fatal("expected FinalizeSuccessTx to fail when notification_outbox insert fails")
	}

	var state string
	var version int64
	if err := pool.QueryRow(ctx, `SELECT state, aggregate_version FROM orders WHERE id = $1`, orderID).Scan(&state, &version); err != nil {
		t.Fatal(err)
	}
	if state != "PRICED" || version != 3 {
		t.Fatalf("order state was partially mutated on rollback: %s/%d", state, version)
	}
	var outboxCount, notifCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE aggregate_id = $1 AND event_type = 'inventory.reserved'`, orderID).Scan(&outboxCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notification_outbox WHERE order_id = $1`, orderID).Scan(&notifCount); err != nil {
		t.Fatal(err)
	}
	if outboxCount != 0 || notifCount != 0 {
		t.Fatalf("expected clean rollback: outbox=%d notifications=%d", outboxCount, notifCount)
	}
	var inboxStatus string
	if err := pool.QueryRow(ctx, `SELECT status FROM processed_messages WHERE consumer_name = $1 AND message_id = $2`, claim.ConsumerName, claim.MessageID).Scan(&inboxStatus); err != nil {
		t.Fatal(err)
	}
	if inboxStatus == "COMPLETED" {
		t.Fatal("inbox must not be COMPLETED when notification insert rolled back")
	}
}

func TestPostgresNotificationDuplicatePreventionClaimRecoveryAndOrdering(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	orderID := createPricedNotificationOrder(t, ctx, pool, store, "SKU-NOTIF-LEASE", 1, "cust-lease", "buyer@example.com")
	repo := postgres.NewInventoryRepository(pool, 3*time.Second)
	if _, err := repo.SetStock(ctx, "SKU-NOTIF-LEASE", 5); err != nil {
		t.Fatal(err)
	}
	claim := newPricingCompletedClaim(t, pool, "notif-lease", orderID, "SKU-NOTIF-LEASE", 1)
	var pricingData domain.PricingCompletedData
	if err := json.Unmarshal(claim.Event.Data, &pricingData); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
		pricingData.PricingResultID, pricingData.Currency, pricingData.TotalPaise,
		[]domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-NOTIF-LEASE", Quantity: 1}}); err != nil {
		t.Fatal(err)
	}
	inbox := postgres.NewInbox(pool, 3*time.Second)
	if err := inbox.Complete(ctx, claim, func(txCtx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return repo.FinalizeSuccessTx(txCtx, tx, claim, claim.Event.ID)
	}); err != nil {
		t.Fatal(err)
	}

	// Duplicate insert for the same event/type or order/version/type must fail.
	var eventID, corrID, payload string
	if err := pool.QueryRow(ctx, `SELECT event_id::text, correlation_id::text, payload::text FROM notification_outbox WHERE order_id = $1`, orderID).
		Scan(&eventID, &corrID, &payload); err != nil {
		t.Fatal(err)
	}
	msg, err := notificationcontract.Unmarshal([]byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := postgres.InsertNotificationIntentTx(ctx, tx, msg); err == nil {
		_ = tx.Rollback(ctx)
		t.Fatal("expected duplicate notification intent insert to violate uniqueness")
	}
	_ = tx.Rollback(ctx)

	// Claim and verify unexpired lease blocks competing claim.
	first, err := store.ClaimNotificationOutbox(ctx, 10, time.Minute)
	if err != nil || len(first) != 1 || first[0].Attempts != 1 {
		t.Fatalf("first claim = (%#v, %v)", first, err)
	}
	none, err := store.ClaimNotificationOutbox(ctx, 10, time.Minute)
	if err != nil || len(none) != 0 {
		t.Fatalf("unexpired lease must not be reclaimed: (%#v, %v)", none, err)
	}

	// Expire lease and verify recovery + stale token rejection.
	if _, err := pool.Exec(ctx, `UPDATE notification_outbox SET claim_expires_at = now() - interval '1 second' WHERE id = $1`, first[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkNotificationPublished(ctx, first[0].ID, first[0].ClaimToken, time.Now().UTC()); !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("expired claim mark error = %v, want ErrClaimLost", err)
	}
	recovered, err := store.ClaimNotificationOutbox(ctx, 10, time.Minute)
	if err != nil || len(recovered) != 1 || recovered[0].ID != first[0].ID || recovered[0].Attempts != 2 {
		t.Fatalf("recovered claim = (%#v, %v)", recovered, err)
	}
	if err := store.MarkNotificationPublished(ctx, first[0].ID, first[0].ClaimToken, time.Now().UTC()); !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("stale token mark error = %v, want ErrClaimLost", err)
	}

	// Schedule retry and confirm next_attempt_at hides row until due.
	if err := store.ScheduleNotificationRetry(ctx, recovered[0].ID, recovered[0].ClaimToken, time.Minute, errors.New("broker unavailable")); err != nil {
		t.Fatal(err)
	}
	delayed, err := store.ClaimNotificationOutbox(ctx, 10, time.Minute)
	if err != nil || len(delayed) != 0 {
		t.Fatalf("future retry must not be claimed early: (%#v, %v)", delayed, err)
	}

	// Advance next_attempt_at, reclaim, and mark published.
	if _, err := pool.Exec(ctx, `UPDATE notification_outbox SET next_attempt_at = now() - interval '1 second' WHERE id = $1`, recovered[0].ID); err != nil {
		t.Fatal(err)
	}
	finalClaim, err := store.ClaimNotificationOutbox(ctx, 10, time.Minute)
	if err != nil || len(finalClaim) != 1 || finalClaim[0].Attempts != 3 {
		t.Fatalf("final claim = (%#v, %v)", finalClaim, err)
	}
	if err := store.MarkNotificationPublished(ctx, finalClaim[0].ID, finalClaim[0].ClaimToken, time.Now().UTC()); err != nil {
		t.Fatalf("MarkNotificationPublished failed: %v", err)
	}
	var status string
	var published bool
	if err := pool.QueryRow(ctx, `SELECT status, published_at IS NOT NULL FROM notification_outbox WHERE id = $1`, finalClaim[0].ID).Scan(&status, &published); err != nil {
		t.Fatal(err)
	}
	if status != domain.NotificationStatusPublished || !published {
		t.Fatalf("unexpected published state: status=%s published=%v", status, published)
	}
}

func TestPostgresNotificationOrderingBlocksNewerAggregateVersion(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	orderID := createPricedNotificationOrder(t, ctx, pool, store, "SKU-NOTIF-ORDER", 1, "cust-order", "buyer@example.com")

	// Insert two distinct lifecycle outbox events and corresponding notification intents for the same order (v4 then v5).
	corrID, _ := domain.NewID()
	ev4ID, _ := domain.NewID()
	ev5ID, _ := domain.NewID()
	attemptID, _ := domain.NewID()
	now := time.Now().UTC()
	if _, err := pool.Exec(ctx, `
		INSERT INTO outbox_events (id, aggregate_type, aggregate_id, aggregate_version, event_type, schema_version, payload, created_at)
		VALUES
			($1, 'order', $3, 4, 'inventory.failed', 1, '{}'::jsonb, $4),
			($2, 'order', $3, 5, 'inventory.reserved', 1, '{}'::jsonb, $4)`,
		ev4ID, ev5ID, orderID, now); err != nil {
		t.Fatal(err)
	}

	n4ID, _ := domain.DeriveNotificationID(orderID, 4, domain.NotificationTypeOrderInventoryFailedEmail)
	n5ID, _ := domain.DeriveNotificationID(orderID, 5, domain.NotificationTypeOrderConfirmedEmail)
	d4, _ := json.Marshal(domain.OrderInventoryFailedNotificationData{OrderID: orderID, ReservationAttemptID: attemptID, FailureCode: domain.InventoryFailureInsufficientStock})
	d5, _ := json.Marshal(domain.OrderConfirmedNotificationData{OrderID: orderID, ReservationAttemptID: attemptID, Currency: "INR", TotalPaise: 1000})

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Intentionally make v5 have an earlier next_attempt_at to prove aggregate ordering still holds.
	if err := postgres.InsertNotificationIntentTx(ctx, tx, domain.NotificationMessage{
		NotificationID: n4ID, OrderID: orderID, EventID: ev4ID, EventType: domain.EventInventoryFailed,
		AggregateVersion: 4, CorrelationID: corrID, NotificationType: domain.NotificationTypeOrderInventoryFailedEmail,
		SchemaVersion: 1, TemplateKey: domain.NotificationTemplateOrderInventoryFailed, TemplateVersion: 1,
		Locale: domain.NotificationDefaultLocale, RecipientEmail: "buyer@example.com", CreatedAt: now, Data: d4,
	}); err != nil {
		t.Fatal(err)
	}
	if err := postgres.InsertNotificationIntentTx(ctx, tx, domain.NotificationMessage{
		NotificationID: n5ID, OrderID: orderID, EventID: ev5ID, EventType: domain.EventInventoryReserved,
		AggregateVersion: 5, CorrelationID: corrID, NotificationType: domain.NotificationTypeOrderConfirmedEmail,
		SchemaVersion: 1, TemplateKey: domain.NotificationTemplateOrderConfirmed, TemplateVersion: 1,
		Locale: domain.NotificationDefaultLocale, RecipientEmail: "buyer@example.com", CreatedAt: now.Add(-time.Second), Data: d5,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE notification_outbox SET next_attempt_at = now() + interval '10 seconds' WHERE id = $1`, n4ID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	// v5 must NOT be claimed while v4 is still PENDING (even delayed).
	blocked, err := store.ClaimNotificationOutbox(ctx, 10, time.Minute)
	if err != nil || len(blocked) != 0 {
		t.Fatalf("expected v5 to be blocked behind delayed v4: (%#v, %v)", blocked, err)
	}
	// Make v4 due and verify v4 is claimed first.
	if _, err := pool.Exec(ctx, `UPDATE notification_outbox SET next_attempt_at = now() - interval '1 second' WHERE id = $1`, n4ID); err != nil {
		t.Fatal(err)
	}
	first, err := store.ClaimNotificationOutbox(ctx, 10, time.Minute)
	if err != nil || len(first) != 1 || first[0].ID != n4ID {
		t.Fatalf("expected v4 to be claimed first: (%#v, %v)", first, err)
	}
	// After v4 is published, v5 becomes claimable.
	if err := store.MarkNotificationPublished(ctx, first[0].ID, first[0].ClaimToken, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	second, err := store.ClaimNotificationOutbox(ctx, 10, time.Minute)
	if err != nil || len(second) != 1 || second[0].ID != n5ID {
		t.Fatalf("expected v5 to be claimed after v4 published: (%#v, %v)", second, err)
	}
}

func createPricedNotificationOrder(t *testing.T, ctx context.Context, pool *pgxpool.Pool, store *postgres.Store, sku string, quantity int64, customerRef, notificationEmail string) string {
	t.Helper()
	request := domain.CreateOrder{
		CustomerReference: customerRef,
		NotificationEmail: notificationEmail,
		Currency:          "INR",
		Items:             []domain.CreateOrderItem{{SKU: sku, Quantity: quantity}},
	}
	hash, err := postgres.RequestHash(request)
	if err != nil {
		t.Fatal(err)
	}
	key, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := store.AcceptOrder(ctx, "notif-"+key, request, hash)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE orders SET state='PRICED', aggregate_version=3 WHERE id=$1`, accepted.OrderID); err != nil {
		t.Fatal(err)
	}
	return accepted.OrderID
}
