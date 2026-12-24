package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/orderapi"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
	"github.com/pragathijp/orderflow/internal/pricingcontract"
)

func TestPostgresGetOrderReturnsPersistedPricingOnlyWhenPriced(t *testing.T) {
	pool, inbox, attempts, claim := newPricingClaim(t, "SKU-READ-MODEL")

	store := postgres.NewStore(pool, 3*time.Second)
	before, err := store.GetOrder(context.Background(), claim.Event.Aggregate.ID)
	if err != nil {
		t.Fatal(err)
	}
	if before.Pricing != nil {
		t.Fatalf("PENDING order exposed pricing: %#v", before.Pricing)
	}

	if _, err := attempts.Ensure(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	pricingState, err := store.GetOrder(context.Background(), claim.Event.Aggregate.ID)
	if err != nil {
		t.Fatal(err)
	}
	if pricingState.State != domain.OrderState("PRICING") || pricingState.Pricing != nil {
		t.Fatalf("PRICING order read model was incorrect: %#v", pricingState)
	}

	attempt, response := stageReadyQuote(t, inbox, attempts, claim)
	if err := inbox.Complete(context.Background(), claim, func(ctx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return attempts.FinalizeSuccessTx(ctx, tx, claim, attempt.ID)
	}); err != nil {
		t.Fatal(err)
	}

	read, err := store.GetOrder(context.Background(), attempt.OrderID)
	if err != nil {
		t.Fatal(err)
	}
	if read.State != domain.OrderState("PRICED") || read.AggregateVersion != 3 || read.Pricing == nil {
		t.Fatalf("priced order read model is incomplete: %#v", read)
	}
	pricing := read.Pricing
	if pricing.ResultID == "" || pricing.QuoteID != response.QuoteID || pricing.Currency != "INR" || pricing.CatalogVersion != response.CatalogVersion || pricing.TotalPaise != response.TotalPaise {
		t.Fatalf("pricing summary mismatch: %#v", pricing)
	}
	if len(pricing.Lines) != 1 || pricing.Lines[0].SKU != "SKU-READ-MODEL" || pricing.Lines[0].Quantity != 2 || pricing.Lines[0].UnitPricePaise != 1250 || pricing.Lines[0].LineTotalPaise != 2500 {
		t.Fatalf("pricing lines mismatch: %#v", pricing.Lines)
	}

	foreignPool, foreignStore := testPostgresStore(t)
	_ = foreignPool
	foreignClaim := newPricingClaimOnPool(t, foreignPool, postgres.NewInbox(foreignPool, 3*time.Second), "SKU-READ-MODEL-FOREIGN")
	foreignOrder, err := foreignStore.GetOrder(context.Background(), foreignClaim.Event.Aggregate.ID)
	if err != nil {
		t.Fatal(err)
	}
	if foreignOrder.Pricing != nil {
		t.Fatalf("unpriced order received another order's pricing: %#v", foreignOrder.Pricing)
	}

	failedPool, failedInbox, failedAttempts, failedClaim := newPricingClaim(t, "SKU-READ-MODEL-FAILED")
	failedAttempt, err := failedAttempts.Ensure(context.Background(), failedClaim)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := failedAttempts.AuthorizeDispatch(context.Background(), failedClaim, failedAttempt.ID, 3); err != nil {
		t.Fatal(err)
	}
	if err := failedAttempts.StageFailure(context.Background(), failedClaim, failedAttempt.ID, postgres.PricingFailureUnknownSKU, 3); err != nil {
		t.Fatal(err)
	}
	if err := failedInbox.Fail(context.Background(), failedClaim, errors.New(postgres.PricingFailureUnknownSKU), func(ctx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return failedAttempts.FinalizeFailureTx(ctx, tx, failedClaim, failedAttempt.ID)
	}); err != nil {
		t.Fatal(err)
	}
	failedStore := postgres.NewStore(failedPool, 3*time.Second)
	failed, err := failedStore.GetOrder(context.Background(), failedAttempt.OrderID)
	if err != nil {
		t.Fatal(err)
	}
	if failed.State != domain.OrderState("FAILED") || failed.FailureCode != postgres.PricingFailureUnknownSKU || failed.Pricing != nil {
		t.Fatalf("failed order read model exposed incorrect pricing: %#v", failed)
	}
}

func TestPostgresGetOrderPricesAreIsolatedBetweenTwoPricedOrders(t *testing.T) {
	pool, _ := testPostgresStore(t)
	inbox := postgres.NewInbox(pool, 3*time.Second)
	_, _, _, claimA := newCustomPricingClaim(t, pool, inbox, []domain.CreateOrderItem{{SKU: "SKU-CROSS-A", Quantity: 2}})
	_, _, _, claimB := newCustomPricingClaim(t, pool, inbox, []domain.CreateOrderItem{{SKU: "SKU-CROSS-B", Quantity: 5}})
	attempts := postgres.NewPricingAttempts(pool, 3*time.Second)

	finalizeTestResponse(t, inbox, attempts, claimA, "catalog-cross-a", []testLine{
		{sku: "SKU-CROSS-A", quantity: 2, unitPrice: 1100, lineTotal: 2200},
	})
	finalizeTestResponse(t, inbox, attempts, claimB, "catalog-cross-b", []testLine{
		{sku: "SKU-CROSS-B", quantity: 5, unitPrice: 3300, lineTotal: 16500},
	})

	store := postgres.NewStore(pool, 3*time.Second)
	orderA, err := store.GetOrder(context.Background(), claimA.Event.Aggregate.ID)
	if err != nil {
		t.Fatal(err)
	}
	orderB, err := store.GetOrder(context.Background(), claimB.Event.Aggregate.ID)
	if err != nil {
		t.Fatal(err)
	}
	if orderA.Pricing == nil || orderB.Pricing == nil {
		t.Fatalf("priced orders missing pricing: A=%#v B=%#v", orderA.Pricing, orderB.Pricing)
	}
	if orderA.ID == orderB.ID ||
		orderA.Pricing.ResultID == orderB.Pricing.ResultID ||
		orderA.Pricing.QuoteID == orderB.Pricing.QuoteID ||
		orderA.Pricing.Currency != "INR" ||
		orderB.Pricing.Currency != "INR" ||
		orderA.Pricing.CatalogVersion != "catalog-cross-a" ||
		orderB.Pricing.CatalogVersion != "catalog-cross-b" ||
		orderA.Pricing.TotalPaise != 2200 ||
		orderB.Pricing.TotalPaise != 16500 {
		t.Fatalf("cross-order pricing summary mismatch: A=%#v B=%#v", orderA.Pricing, orderB.Pricing)
	}
	if len(orderA.Pricing.Lines) != 1 || orderA.Pricing.Lines[0].SKU != "SKU-CROSS-A" ||
		orderA.Pricing.Lines[0].Quantity != 2 || orderA.Pricing.Lines[0].UnitPricePaise != 1100 ||
		orderA.Pricing.Lines[0].LineTotalPaise != 2200 ||
		len(orderB.Pricing.Lines) != 1 || orderB.Pricing.Lines[0].SKU != "SKU-CROSS-B" ||
		orderB.Pricing.Lines[0].Quantity != 5 || orderB.Pricing.Lines[0].UnitPricePaise != 3300 ||
		orderB.Pricing.Lines[0].LineTotalPaise != 16500 ||
		len(orderA.Items) != 1 || orderA.Items[0].Quantity != 2 ||
		len(orderB.Items) != 1 || orderB.Items[0].Quantity != 5 {
		t.Fatalf("cross-order pricing lines leaked or mismatched: A=%#v B=%#v", orderA.Pricing.Lines, orderB.Pricing.Lines)
	}
}

func TestPostgresGetOrderMultipleLinesOrderedAndNotDuplicated(t *testing.T) {
	pool, _ := testPostgresStore(t)
	inbox := postgres.NewInbox(pool, 3*time.Second)
	_, _, attempts, claim := newCustomPricingClaim(t, pool, inbox,
		[]domain.CreateOrderItem{
			{SKU: "SKU-LINE-A", Quantity: 2},
			{SKU: "SKU-LINE-B", Quantity: 3},
			{SKU: "SKU-LINE-C", Quantity: 4},
		})
	responseLines := []testLine{
		{sku: "SKU-LINE-A", quantity: 2, unitPrice: 100, lineTotal: 200},
		{sku: "SKU-LINE-B", quantity: 3, unitPrice: 200, lineTotal: 600},
		{sku: "SKU-LINE-C", quantity: 4, unitPrice: 300, lineTotal: 1200},
	}
	finalizeTestResponse(t, inbox, attempts, claim, "catalog-three-lines", responseLines)

	var resultID string
	if err := pool.QueryRow(context.Background(), `SELECT id::text FROM pricing_results WHERE order_id=$1`, claim.Event.Aggregate.ID).Scan(&resultID); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `DELETE FROM pricing_result_lines WHERE pricing_result_id=$1`, resultID); err != nil {
		t.Fatal(err)
	}
	for _, line := range []struct {
		number int
		testLine
	}{
		{number: 3, testLine: responseLines[2]},
		{number: 1, testLine: responseLines[0]},
		{number: 2, testLine: responseLines[1]},
	} {
		if _, err := pool.Exec(ctx, `INSERT INTO pricing_result_lines
			(pricing_result_id,order_id,line_number,sku,quantity,unit_price_paise,line_total_paise)
			VALUES($1,$2,$3,$4,$5,$6,$7)`,
			resultID, claim.Event.Aggregate.ID, line.number, line.sku, line.quantity, line.unitPrice, line.lineTotal); err != nil {
			t.Fatal(err)
		}
	}

	read, err := postgres.NewStore(pool, 3*time.Second).GetOrder(ctx, claim.Event.Aggregate.ID)
	if err != nil {
		t.Fatal(err)
	}
	if read.Pricing == nil || len(read.Pricing.Lines) != 3 {
		t.Fatalf("multiple-line pricing is missing or incomplete: %#v", read.Pricing)
	}
	want := []testLine(responseLines)
	for index, line := range read.Pricing.Lines {
		if line.SKU != want[index].sku || line.Quantity != want[index].quantity ||
			line.UnitPricePaise != want[index].unitPrice || line.LineTotalPaise != want[index].lineTotal {
			t.Fatalf("line %d is wrong or unordered: got=%#v want=%#v", index+1, line, want[index])
		}
	}
	seen := make(map[string]int)
	for _, line := range read.Pricing.Lines {
		seen[line.SKU]++
	}
	for _, line := range want {
		if seen[line.sku] != 1 {
			t.Fatalf("pricing line %s duplicated or missing: %#v", line.sku, seen)
		}
	}
	if read.Pricing.TotalPaise != 2000 {
		t.Fatalf("three-line total=%d, want 2000", read.Pricing.TotalPaise)
	}
}

func TestPostgresGetOrderLargeInt64PaisePreserved(t *testing.T) {
	pool, _ := testPostgresStore(t)
	inbox := postgres.NewInbox(pool, 3*time.Second)
	_, _, attempts, claim := newCustomPricingClaim(t, pool, inbox,
		[]domain.CreateOrderItem{{SKU: "SKU-LARGE-PAISE", Quantity: 1}})
	maxInt64 := int64(9223372036854775807)
	finalizeTestResponse(t, inbox, attempts, claim, "catalog-large-paise", []testLine{
		{sku: "SKU-LARGE-PAISE", quantity: 1, unitPrice: maxInt64, lineTotal: maxInt64},
	})

	read, err := postgres.NewStore(pool, 3*time.Second).GetOrder(context.Background(), claim.Event.Aggregate.ID)
	if err != nil {
		t.Fatal(err)
	}
	if read.Pricing == nil || read.Pricing.TotalPaise != maxInt64 ||
		len(read.Pricing.Lines) != 1 ||
		read.Pricing.Lines[0].UnitPricePaise != maxInt64 ||
		read.Pricing.Lines[0].LineTotalPaise != maxInt64 {
		t.Fatalf("large PostgreSQL paise value changed: %#v", read.Pricing)
	}
	encoded, err := json.Marshal(read)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"total_paise":9223372036854775807`) ||
		!strings.Contains(string(encoded), `"unit_price_paise":9223372036854775807`) ||
		!strings.Contains(string(encoded), `"line_total_paise":9223372036854775807`) {
		t.Fatalf("JSON did not preserve integer paise: %s", encoded)
	}
}

func TestPostgresGetOrderMissingAndIncompletePricingAreNotExposed(t *testing.T) {
	t.Run("missing result", func(t *testing.T) {
		pool, _, _, claim := newPricingClaim(t, "SKU-MISSING-PRICING")
		if _, err := pool.Exec(context.Background(), `UPDATE orders SET state='PRICED',aggregate_version=3 WHERE id=$1`, claim.Event.Aggregate.ID); err != nil {
			t.Fatal(err)
		}
		read, err := postgres.NewStore(pool, 3*time.Second).GetOrder(context.Background(), claim.Event.Aggregate.ID)
		if err != nil {
			t.Fatal(err)
		}
		if read.Pricing != nil {
			t.Fatalf("priced order without result exposed fabricated pricing: %#v", read.Pricing)
		}
	})

	t.Run("missing all lines", func(t *testing.T) {
		pool, _ := testPostgresStore(t)
		inbox := postgres.NewInbox(pool, 3*time.Second)
		_, _, attempts, claim := newCustomPricingClaim(t, pool, inbox,
			[]domain.CreateOrderItem{{SKU: "SKU-MISSING-LINES", Quantity: 2}})
		finalizeTestResponse(t, inbox, attempts, claim, "catalog-missing-lines", []testLine{
			{sku: "SKU-MISSING-LINES", quantity: 2, unitPrice: 100, lineTotal: 200},
		})
		if _, err := pool.Exec(context.Background(), `DELETE FROM pricing_result_lines WHERE order_id=$1`, claim.Event.Aggregate.ID); err != nil {
			t.Fatal(err)
		}
		read, err := postgres.NewStore(pool, 3*time.Second).GetOrder(context.Background(), claim.Event.Aggregate.ID)
		if err != nil {
			t.Fatal(err)
		}
		if read.Pricing != nil {
			t.Fatalf("pricing summary with missing lines was exposed: %#v", read.Pricing)
		}
	})

	t.Run("partial lines", func(t *testing.T) {
		pool, _ := testPostgresStore(t)
		inbox := postgres.NewInbox(pool, 3*time.Second)
		_, _, attempts, claim := newCustomPricingClaim(t, pool, inbox,
			[]domain.CreateOrderItem{
				{SKU: "SKU-PARTIAL-A", Quantity: 1},
				{SKU: "SKU-PARTIAL-B", Quantity: 1},
			})
		finalizeTestResponse(t, inbox, attempts, claim, "catalog-partial-lines", []testLine{
			{sku: "SKU-PARTIAL-A", quantity: 1, unitPrice: 100, lineTotal: 100},
			{sku: "SKU-PARTIAL-B", quantity: 1, unitPrice: 200, lineTotal: 200},
		})
		if _, err := pool.Exec(context.Background(), `DELETE FROM pricing_result_lines WHERE order_id=$1 AND line_number=2`, claim.Event.Aggregate.ID); err != nil {
			t.Fatal(err)
		}
		read, err := postgres.NewStore(pool, 3*time.Second).GetOrder(context.Background(), claim.Event.Aggregate.ID)
		if err != nil {
			t.Fatal(err)
		}
		if read.Pricing != nil {
			t.Fatalf("partial pricing result was exposed: %#v", read.Pricing)
		}
	})
}

func TestPostgresGetOrderSuppressesInconsistentPricing(t *testing.T) {
	t.Run("incorrect total", func(t *testing.T) {
		pool, _ := testPostgresStore(t)
		inbox := postgres.NewInbox(pool, 3*time.Second)
		_, _, attempts, claim := newCustomPricingClaim(t, pool, inbox,
			[]domain.CreateOrderItem{{SKU: "SKU-WRONG-TOTAL", Quantity: 1}})
		finalizeTestResponse(t, inbox, attempts, claim, "catalog-wrong-total", []testLine{
			{sku: "SKU-WRONG-TOTAL", quantity: 1, unitPrice: 100, lineTotal: 100},
		})
		// Deliberately corrupt the persisted summary to verify defensive read behavior.
		if _, err := pool.Exec(context.Background(), `UPDATE pricing_results SET total_paise=101 WHERE order_id=$1`, claim.Event.Aggregate.ID); err != nil {
			t.Fatal(err)
		}
		read, err := postgres.NewStore(pool, 3*time.Second).GetOrder(context.Background(), claim.Event.Aggregate.ID)
		if err != nil {
			t.Fatal(err)
		}
		if read.Pricing != nil {
			t.Fatalf("inconsistent pricing total was exposed: %#v", read.Pricing)
		}
	})

	t.Run("sum overflow", func(t *testing.T) {
		pool, _ := testPostgresStore(t)
		inbox := postgres.NewInbox(pool, 3*time.Second)
		_, _, attempts, claim := newCustomPricingClaim(t, pool, inbox,
			[]domain.CreateOrderItem{
				{SKU: "SKU-OVERFLOW-A", Quantity: 1},
				{SKU: "SKU-OVERFLOW-B", Quantity: 1},
			})
		finalizeTestResponse(t, inbox, attempts, claim, "catalog-overflow", []testLine{
			{sku: "SKU-OVERFLOW-A", quantity: 1, unitPrice: 100, lineTotal: 100},
			{sku: "SKU-OVERFLOW-B", quantity: 1, unitPrice: 200, lineTotal: 200},
		})
		var resultID string
		if err := pool.QueryRow(context.Background(), `SELECT id::text FROM pricing_results WHERE order_id=$1`, claim.Event.Aggregate.ID).Scan(&resultID); err != nil {
			t.Fatal(err)
		}
		// Both line values satisfy the schema; their sum exceeds int64.
		if _, err := pool.Exec(context.Background(), `UPDATE pricing_result_lines
			SET unit_price_paise=CASE line_number WHEN 1 THEN 9223372036854775807 ELSE 1 END,
			    line_total_paise=CASE line_number WHEN 1 THEN 9223372036854775807 ELSE 1 END
			WHERE pricing_result_id=$1`, resultID); err != nil {
			t.Fatal(err)
		}
		read, err := postgres.NewStore(pool, 3*time.Second).GetOrder(context.Background(), claim.Event.Aggregate.ID)
		if err != nil {
			t.Fatal(err)
		}
		if read.Pricing != nil {
			t.Fatalf("overflowing pricing lines were exposed: %#v", read.Pricing)
		}
	})

	t.Run("wrong aggregate version", func(t *testing.T) {
		pool, _ := testPostgresStore(t)
		inbox := postgres.NewInbox(pool, 3*time.Second)
		_, _, attempts, claim := newCustomPricingClaim(t, pool, inbox,
			[]domain.CreateOrderItem{{SKU: "SKU-WRONG-VERSION", Quantity: 1}})
		finalizeTestResponse(t, inbox, attempts, claim, "catalog-wrong-version", []testLine{
			{sku: "SKU-WRONG-VERSION", quantity: 1, unitPrice: 100, lineTotal: 100},
		})
		// Deliberately make the finalized order inconsistent with B3's lifecycle version.
		if _, err := pool.Exec(context.Background(), `UPDATE orders SET aggregate_version=4 WHERE id=$1`, claim.Event.Aggregate.ID); err != nil {
			t.Fatal(err)
		}
		read, err := postgres.NewStore(pool, 3*time.Second).GetOrder(context.Background(), claim.Event.Aggregate.ID)
		if err != nil {
			t.Fatal(err)
		}
		if read.State != domain.OrderState("PRICED") || read.AggregateVersion != 4 || read.Pricing != nil {
			t.Fatalf("inconsistent PRICED aggregate exposed pricing: %#v", read)
		}
	})
}

func TestPostgresConcurrentIdempotencyAndOutbox(t *testing.T) {
	pool, store := testPostgresStore(t)
	handler := orderapi.NewHandler(store)
	const count = 16
	responses := make(chan domain.AcceptedOrder, count)
	errorsCh := make(chan error, count)
	var wait sync.WaitGroup
	for i := 0; i < count; i++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			recorder := integrationPost(handler, "integration-same-key", `{"currency":"INR","items":[{"sku":"SKU-1","quantity":2}]}`)
			if recorder.Code != http.StatusAccepted {
				errorsCh <- fmt.Errorf("POST status = %d: %s", recorder.Code, recorder.Body.String())
				return
			}
			var response domain.AcceptedOrder
			if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
				errorsCh <- err
				return
			}
			responses <- response
		}()
	}
	wait.Wait()
	close(responses)
	close(errorsCh)
	for err := range errorsCh {
		t.Fatal(err)
	}
	var accepted domain.AcceptedOrder
	for response := range responses {
		if accepted.OrderID == "" {
			accepted = response
			continue
		}
		if response != accepted {
			t.Fatalf("responses differ: %#v and %#v", response, accepted)
		}
	}

	var orderCount, itemCount, idemCount, outboxCount int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM orders`).Scan(&orderCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM order_items`).Scan(&itemCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM api_idempotency WHERE idempotency_key = $1`, "integration-same-key").Scan(&idemCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events WHERE aggregate_id = $1`, accepted.OrderID).Scan(&outboxCount); err != nil {
		t.Fatal(err)
	}
	if orderCount != 1 || itemCount != 1 || idemCount != 1 || outboxCount != 1 {
		t.Fatalf("row counts: orders=%d items=%d idempotency=%d outbox=%d; want 1 each", orderCount, itemCount, idemCount, outboxCount)
	}
	var eventType string
	var schemaVersion int
	var aggregateVersion int64
	var eventOrderID string
	if err := pool.QueryRow(context.Background(), `
		SELECT event_type, schema_version, (payload->'aggregate'->>'version')::bigint, payload->'data'->>'order_id'
		FROM outbox_events WHERE aggregate_id = $1`, accepted.OrderID).Scan(&eventType, &schemaVersion, &aggregateVersion, &eventOrderID); err != nil {
		t.Fatal(err)
	}
	if eventType != "order.created" || schemaVersion != 1 || aggregateVersion != 1 || eventOrderID != accepted.OrderID {
		t.Fatalf("unexpected outbox event type=%q schema=%d aggregate_version=%d order_id=%q", eventType, schemaVersion, aggregateVersion, eventOrderID)
	}

	conflict := integrationPost(handler, "integration-same-key", `{"currency":"INR","items":[{"sku":"SKU-1","quantity":5}]}`)
	if conflict.Code != http.StatusConflict {
		t.Fatalf("different payload status=%d, want 409", conflict.Code)
	}

	status := httptest.NewRecorder()
	handler.ServeHTTP(status, httptest.NewRequest(http.MethodGet, "/v1/orders/"+accepted.OrderID, nil))
	if status.Code != http.StatusOK {
		t.Fatalf("GET status=%d, want 200; body=%s", status.Code, status.Body.String())
	}
}

func TestPostgresRollsBackWhenOutboxInsertFails(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `CREATE FUNCTION reject_test_outbox() RETURNS trigger AS $$ BEGIN RAISE EXCEPTION 'forced outbox failure'; END; $$ LANGUAGE plpgsql`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `CREATE TRIGGER reject_test_outbox BEFORE INSERT ON outbox_events FOR EACH ROW EXECUTE FUNCTION reject_test_outbox()`)
	if err != nil {
		t.Fatal(err)
	}

	recorder := integrationPost(orderapi.NewHandler(store), "rollback-key", `{"currency":"INR","items":[{"sku":"SKU-ROLLBACK","quantity":1}]}`)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("POST status=%d, want 503; body=%s", recorder.Code, recorder.Body.String())
	}
	for table, query := range map[string]string{
		"orders":          `SELECT count(*) FROM orders`,
		"order_items":     `SELECT count(*) FROM order_items`,
		"api_idempotency": `SELECT count(*) FROM api_idempotency WHERE idempotency_key = 'rollback-key'`,
		"outbox_events":   `SELECT count(*) FROM outbox_events`,
	} {
		var count int
		if err := pool.QueryRow(ctx, query).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 0 {
			t.Errorf("%s has %d rows after failed transaction, want 0", table, count)
		}
	}
}

type testLine struct {
	sku       string
	quantity  int64
	unitPrice int64
	lineTotal int64
}

func newCustomPricingClaim(t *testing.T, pool *pgxpool.Pool, inbox *postgres.Inbox, items []domain.CreateOrderItem) (*pgxpool.Pool, *postgres.Inbox, *postgres.PricingAttempts, postgres.InboxClaim) {
	t.Helper()
	ctx := context.Background()
	request := domain.CreateOrder{Currency: "INR", Items: items}
	hash, err := postgres.RequestHash(request)
	if err != nil {
		t.Fatal(err)
	}
	key, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := postgres.NewStore(pool, 3*time.Second).AcceptOrder(ctx, "read-model-"+key, request, hash)
	if err != nil {
		t.Fatal(err)
	}
	var payload string
	if err := pool.QueryRow(ctx, `SELECT payload::text FROM outbox_events WHERE aggregate_id=$1 AND event_type='order.created'`, accepted.OrderID).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if _, err := inbox.Receive(ctx, "pricing-worker-test", []byte(payload)); err != nil {
		t.Fatal(err)
	}
	claims, err := inbox.Claim(ctx, "pricing-worker-test", 1, time.Minute)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claim custom pricing order: claims=%d err=%v", len(claims), err)
	}
	attempts := postgres.NewPricingAttempts(pool, 3*time.Second)
	return pool, inbox, attempts, claims[0]
}

func finalizeTestResponse(t *testing.T, inbox *postgres.Inbox, attempts *postgres.PricingAttempts, claim postgres.InboxClaim, catalogVersion string, lines []testLine) {
	t.Helper()
	attempt, err := attempts.Ensure(context.Background(), claim)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := attempts.AuthorizeDispatch(context.Background(), claim, attempt.ID, 3); err != nil {
		t.Fatal(err)
	}
	response := testPricingResponse(attempt.Request)
	response.CatalogVersion = catalogVersion
	response.Items = make([]pricingcontract.QuoteResponseItem, len(lines))
	var total int64
	for index, line := range lines {
		response.Items[index] = pricingcontract.QuoteResponseItem{
			LineNumber: int64(index + 1), SKU: line.sku, Quantity: line.quantity,
			UnitPricePaise: line.unitPrice, LineTotalPaise: line.lineTotal,
		}
		total += line.lineTotal
	}
	response.TotalPaise = total
	if err := attempts.StageResponse(context.Background(), claim, attempt.ID, response); err != nil {
		t.Fatal(err)
	}
	if err := inbox.Complete(context.Background(), claim, func(ctx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return attempts.FinalizeSuccessTx(ctx, tx, claim, attempt.ID)
	}); err != nil {
		t.Fatal(err)
	}
}

func testPostgresStore(t *testing.T) (*pgxpool.Pool, *postgres.Store) {
	t.Helper()
	databaseURL := os.Getenv("ORDERFLOW_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("set ORDERFLOW_TEST_DATABASE_URL to the dedicated local 127.0.0.1:5434/orderflow_test database to run PostgreSQL integration tests")
	}
	if err := validateTestDatabaseURL(databaseURL); err != nil {
		t.Fatal(err)
	}

	adminConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal("ORDERFLOW_TEST_DATABASE_URL contains invalid PostgreSQL connection settings")
	}
	adminPool, err := pgxpool.NewWithConfig(context.Background(), adminConfig)
	if err != nil {
		t.Fatal("could not create PostgreSQL test pool")
	}
	if err := adminPool.Ping(context.Background()); err != nil {
		adminPool.Close()
		t.Fatal("could not connect to the dedicated PostgreSQL test database")
	}
	id, err := domain.NewID()
	if err != nil {
		adminPool.Close()
		t.Fatal(err)
	}
	schema := "orderflow_test_" + strings.ReplaceAll(id, "-", "")
	if _, err := adminPool.Exec(context.Background(), `CREATE SCHEMA "`+schema+`"`); err != nil {
		adminPool.Close()
		t.Fatalf("create isolated test schema: %v", err)
	}

	schemaConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	schemaConfig.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(context.Background(), schemaConfig)
	if err != nil {
		_, _ = adminPool.Exec(context.Background(), `DROP SCHEMA "`+schema+`" CASCADE`)
		adminPool.Close()
		t.Fatalf("create isolated schema pool: %v", err)
	}
	if err := pool.Ping(context.Background()); err != nil {
		pool.Close()
		_, _ = adminPool.Exec(context.Background(), `DROP SCHEMA "`+schema+`" CASCADE`)
		adminPool.Close()
		t.Fatalf("connect to isolated schema: %v", err)
	}

	migrationPaths, err := filepath.Glob(filepath.Join("..", "..", "..", "db", "migrations", "*.sql"))
	if err != nil {
		t.Fatal(err)
	}
	for _, migrationPath := range migrationPaths {
		migration, err := os.ReadFile(migrationPath)
		if err != nil {
			t.Fatalf("read migration %s: %v", migrationPath, err)
		}
		sqlText := string(migration)
		upMarker, downMarker := "-- +goose Up", "-- +goose Down"
		upIndex, downIndex := strings.Index(sqlText, upMarker), strings.Index(sqlText, downMarker)
		if upIndex < 0 || downIndex <= upIndex {
			t.Fatalf("migration %s is missing Goose Up/Down markers", migrationPath)
		}
		upSQL := strings.TrimSpace(sqlText[upIndex+len(upMarker) : downIndex])
		if _, err := pool.Exec(context.Background(), upSQL); err != nil {
			t.Fatalf("apply migration %s in isolated test schema: %v", migrationPath, err)
		}
	}

	t.Cleanup(func() {
		pool.Close()
		_, _ = adminPool.Exec(context.Background(), `DROP SCHEMA "`+schema+`" CASCADE`)
		adminPool.Close()
	})
	return pool, postgres.NewStore(pool, 3*time.Second)
}

func integrationPost(handler http.Handler, key, body string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/orders", strings.NewReader(body))
	request.Header.Set("Idempotency-Key", key)
	handler.ServeHTTP(recorder, request)
	return recorder
}
