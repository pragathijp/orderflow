package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/eventcontract"
	"github.com/pragathijp/orderflow/internal/platform/postgres"
)

func TestPostgresInventoryReservationSuccessAndDuplicate(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-INVENTORY-SUCCESS", 3)
	operationID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.SetStock(ctx, "SKU-INVENTORY-SUCCESS", 10); err != nil {
		t.Fatal(err)
	}
	items := []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-INVENTORY-SUCCESS", Quantity: 3}}

	first, err := repository.Reserve(ctx, operationID, orderID, items)
	if err != nil {
		t.Fatal(err)
	}
	if first.Outcome != domain.InventoryOutcomeSucceeded || first.OperationID != operationID || first.OrderID != orderID {
		t.Fatalf("unexpected first reservation result: %#v", first)
	}
	stock, err := repository.GetStock(ctx, "SKU-INVENTORY-SUCCESS")
	if err != nil {
		t.Fatal(err)
	}
	if stock.AvailableQuantity != 7 || stock.ReservedQuantity != 3 {
		t.Fatalf("successful stock state=%#v, want available=7 reserved=3", stock)
	}

	second, err := repository.Reserve(ctx, operationID, orderID, items)
	if err != nil {
		t.Fatal(err)
	}
	if second != first {
		t.Fatalf("duplicate result=%#v, want original=%#v", second, first)
	}
	stock, err = repository.GetStock(ctx, "SKU-INVENTORY-SUCCESS")
	if err != nil {
		t.Fatal(err)
	}
	if stock.AvailableQuantity != 7 || stock.ReservedQuantity != 3 {
		t.Fatalf("duplicate reservation changed stock: %#v", stock)
	}
	var lineCount, attemptCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM inventory_reservation_attempts WHERE id=$1`, operationID).Scan(&attemptCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM inventory_reservation_lines WHERE attempt_id=$1`, operationID).Scan(&lineCount); err != nil {
		t.Fatal(err)
	}
	if attemptCount != 1 || lineCount != 1 {
		t.Fatalf("duplicate reservation persisted extra rows: attempts=%d lines=%d", attemptCount, lineCount)
	}
}

func TestPostgresInventoryInsufficientStockIsAtomic(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-INVENTORY-MISSING", 4)
	operationID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}

	result, err := repository.Reserve(ctx, operationID, orderID,
		[]domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-INVENTORY-MISSING", Quantity: 4}})
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != domain.InventoryOutcomeInsufficientStock ||
		result.FailureCode != domain.InventoryFailureInsufficientStock {
		t.Fatalf("unexpected insufficient-stock result: %#v", result)
	}
	if _, err := repository.GetStock(ctx, "SKU-INVENTORY-MISSING"); !errors.Is(err, postgres.ErrNotFound) {
		t.Fatalf("missing stock unexpectedly created a stock row: %v", err)
	}
	var outcome, failureCode string
	if err := pool.QueryRow(ctx, `SELECT outcome,COALESCE(failure_code,'') FROM inventory_reservation_attempts WHERE id=$1`, operationID).
		Scan(&outcome, &failureCode); err != nil {
		t.Fatal(err)
	}
	if outcome != "INSUFFICIENT_STOCK" || failureCode != "insufficient_stock" {
		t.Fatalf("insufficient outcome not persisted: outcome=%s failure=%s", outcome, failureCode)
	}
}

func TestPostgresInventoryInsufficientStockDuplicateIsIdempotent(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-INSUFFICIENT-DUPLICATE", 4)
	if _, err := repository.SetStock(ctx, "SKU-INSUFFICIENT-DUPLICATE", 1); err != nil {
		t.Fatal(err)
	}
	operationID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	items := []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-INSUFFICIENT-DUPLICATE", Quantity: 4}}
	first, err := repository.Reserve(ctx, operationID, orderID, items)
	if err != nil {
		t.Fatal(err)
	}
	second, err := repository.Reserve(ctx, operationID, orderID, items)
	if err != nil {
		t.Fatal(err)
	}
	if first.Outcome != domain.InventoryOutcomeInsufficientStock ||
		second != first {
		t.Fatalf("insufficient duplicate results: first=%#v second=%#v", first, second)
	}
	stock, err := repository.GetStock(ctx, "SKU-INSUFFICIENT-DUPLICATE")
	if err != nil {
		t.Fatal(err)
	}
	if stock.AvailableQuantity != 1 || stock.ReservedQuantity != 0 {
		t.Fatalf("insufficient duplicate changed stock: %#v", stock)
	}
	var attemptCount, lineCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM inventory_reservation_attempts WHERE id=$1`, operationID).Scan(&attemptCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM inventory_reservation_lines WHERE attempt_id=$1`, operationID).Scan(&lineCount); err != nil {
		t.Fatal(err)
	}
	if attemptCount != 1 || lineCount != 1 {
		t.Fatalf("insufficient duplicate added rows: attempts=%d lines=%d", attemptCount, lineCount)
	}
}

func TestPostgresInventoryMultiItemReservationIsAtomic(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	orderID := createPricedInventoryOrderWithItems(t, ctx, pool, store, []domain.CreateOrderItem{
		{SKU: "SKU-MULTI-A", Quantity: 2},
		{SKU: "SKU-MULTI-B", Quantity: 3},
	})
	if _, err := repository.SetStock(ctx, "SKU-MULTI-A", 10); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.SetStock(ctx, "SKU-MULTI-B", 2); err != nil {
		t.Fatal(err)
	}
	operationID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	result, err := repository.Reserve(ctx, operationID, orderID,
		[]domain.InventoryReservationItem{
			{LineNumber: 1, SKU: "SKU-MULTI-A", Quantity: 2},
			{LineNumber: 2, SKU: "SKU-MULTI-B", Quantity: 3},
		})
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != domain.InventoryOutcomeInsufficientStock {
		t.Fatalf("multi-item result=%#v, want insufficient stock", result)
	}
	stockA, err := repository.GetStock(ctx, "SKU-MULTI-A")
	if err != nil {
		t.Fatal(err)
	}
	stockB, err := repository.GetStock(ctx, "SKU-MULTI-B")
	if err != nil {
		t.Fatal(err)
	}
	if stockA.AvailableQuantity != 10 || stockA.ReservedQuantity != 0 ||
		stockB.AvailableQuantity != 2 || stockB.ReservedQuantity != 0 {
		t.Fatalf("multi-item failure partially changed stock: A=%#v B=%#v", stockA, stockB)
	}
}

func TestPostgresInventorySameSkuMultipleLinesUseSequentialSnapshots(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	orderID := createPricedInventoryOrderWithItems(t, ctx, pool, store, []domain.CreateOrderItem{
		{SKU: "SKU-SAME-LINE-A", Quantity: 2},
		{SKU: "SKU-SAME-LINE-A", Quantity: 3},
	})
	if _, err := repository.SetStock(ctx, "SKU-SAME-LINE-A", 10); err != nil {
		t.Fatal(err)
	}
	operationID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	result, err := repository.Reserve(ctx, operationID, orderID,
		[]domain.InventoryReservationItem{
			{LineNumber: 1, SKU: "SKU-SAME-LINE-A", Quantity: 2},
			{LineNumber: 2, SKU: "SKU-SAME-LINE-A", Quantity: 3},
		})
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != domain.InventoryOutcomeSucceeded {
		t.Fatalf("same-SKU reservation result=%#v, want success", result)
	}
	stock, err := repository.GetStock(ctx, "SKU-SAME-LINE-A")
	if err != nil {
		t.Fatal(err)
	}
	if stock.AvailableQuantity != 5 || stock.ReservedQuantity != 5 {
		t.Fatalf("same-SKU final stock=%#v, want available=5 reserved=5", stock)
	}

	rows, err := pool.Query(ctx, `
		SELECT line_number,quantity_requested,available_before,available_after,reserved_before,reserved_after
		FROM inventory_reservation_lines
		WHERE attempt_id=$1
		ORDER BY line_number`, operationID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	type snapshot struct {
		line                                      int64
		quantity, availableBefore, availableAfter int64
		reservedBefore, reservedAfter             int64
	}
	var snapshots []snapshot
	for rows.Next() {
		var got snapshot
		if err := rows.Scan(&got.line, &got.quantity, &got.availableBefore, &got.availableAfter, &got.reservedBefore, &got.reservedAfter); err != nil {
			t.Fatal(err)
		}
		snapshots = append(snapshots, got)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(snapshots) != 2 ||
		snapshots[0] != (snapshot{line: 1, quantity: 2, availableBefore: 10, availableAfter: 8, reservedBefore: 0, reservedAfter: 2}) ||
		snapshots[1] != (snapshot{line: 2, quantity: 3, availableBefore: 8, availableAfter: 5, reservedBefore: 2, reservedAfter: 5}) {
		t.Fatalf("same-SKU sequential snapshots=%#v", snapshots)
	}
}

func TestPostgresInventoryConcurrentReservationsNeverOversell(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	if _, err := repository.SetStock(ctx, "SKU-CONCURRENT-INVENTORY", 10); err != nil {
		t.Fatal(err)
	}

	const callerCount = 20
	orders := make([]string, callerCount)
	operations := make([]string, callerCount)
	for index := range callerCount {
		orders[index] = createPricedInventoryOrder(t, ctx, pool, store, "SKU-CONCURRENT-INVENTORY", 1)
		operationID, err := domain.NewID()
		if err != nil {
			t.Fatal(err)
		}
		operations[index] = operationID
	}

	start := make(chan struct{})
	ready := make(chan struct{}, callerCount)
	results := make(chan domain.InventoryReservationResult, callerCount)
	errorsCh := make(chan error, callerCount)
	var wait sync.WaitGroup
	for index := range callerCount {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			ready <- struct{}{}
			<-start
			result, err := repository.Reserve(context.Background(), operations[index], orders[index],
				[]domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-CONCURRENT-INVENTORY", Quantity: 1}})
			if err != nil {
				errorsCh <- err
				return
			}
			results <- result
		}(index)
	}
	for range callerCount {
		<-ready
	}
	close(start)
	wait.Wait()
	close(results)
	close(errorsCh)
	for err := range errorsCh {
		t.Fatal(err)
	}
	successes := 0
	for result := range results {
		if result.Outcome == domain.InventoryOutcomeSucceeded {
			successes++
		} else if result.Outcome != domain.InventoryOutcomeInsufficientStock {
			t.Fatalf("unexpected concurrent outcome: %#v", result)
		}
	}
	if successes != 10 {
		t.Fatalf("successful reservations=%d, want 10", successes)
	}
	stock, err := repository.GetStock(ctx, "SKU-CONCURRENT-INVENTORY")
	if err != nil {
		t.Fatal(err)
	}
	if stock.AvailableQuantity != 0 || stock.ReservedQuantity != 10 {
		t.Fatalf("concurrent stock state=%#v, want available=0 reserved=10", stock)
	}
}

func TestPostgresInventoryInvalidInputsAndItemMismatch(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-INVENTORY-VALID", 2)
	operationID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name      string
		items     []domain.InventoryReservationItem
		operation string
		want      error
	}{
		{name: "negative quantity", items: []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-INVENTORY-VALID", Quantity: -1}}, operation: operationID, want: postgres.ErrInvalidInventoryReservation},
		{name: "missing SKU", items: []domain.InventoryReservationItem{{LineNumber: 1, SKU: "", Quantity: 1}}, operation: operationID, want: postgres.ErrInvalidInventoryReservation},
		{name: "duplicate line", items: []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-INVENTORY-VALID", Quantity: 1}, {LineNumber: 1, SKU: "SKU-INVENTORY-VALID", Quantity: 1}}, operation: operationID, want: postgres.ErrInvalidInventoryReservation},
		{name: "wrong persisted quantity", items: []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-INVENTORY-VALID", Quantity: 3}}, operation: operationID, want: postgres.ErrInventoryItemConflict},
		{name: "wrong SKU", items: []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-WRONG", Quantity: 2}}, operation: operationID, want: postgres.ErrInventoryItemConflict},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := repository.Reserve(ctx, test.operation, orderID, test.items)
			if !errors.Is(err, test.want) {
				t.Fatalf("Reserve error=%v, want %v", err, test.want)
			}
		})
	}
	if _, err := pool.Exec(ctx, `UPDATE orders SET state='PENDING',aggregate_version=1 WHERE id=$1`, orderID); err != nil {
		t.Fatal(err)
	}
	newOperationID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.Reserve(ctx, newOperationID, orderID,
		[]domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-INVENTORY-VALID", Quantity: 2}}); !errors.Is(err, postgres.ErrInventoryOrderConflict) {
		t.Fatalf("PENDING order reservation error=%v, want order conflict", err)
	}
	if _, err := repository.SetStock(ctx, "SKU-INVENTORY-VALID", -1); !errors.Is(err, postgres.ErrInvalidInventoryReservation) {
		t.Fatalf("negative stock error=%v, want invalid reservation", err)
	}
}

func TestPostgresInventoryUUIDCaseIsCanonicalized(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-UUID-CANONICAL", 1)
	if _, err := repository.SetStock(ctx, "SKU-UUID-CANONICAL", 5); err != nil {
		t.Fatal(err)
	}
	operationID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	items := []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-UUID-CANONICAL", Quantity: 1}}
	first, err := repository.Reserve(ctx, strings.ToUpper(operationID), strings.ToUpper(orderID), items)
	if err != nil {
		t.Fatal(err)
	}
	second, err := repository.Reserve(ctx, operationID, orderID, items)
	if err != nil {
		t.Fatal(err)
	}
	if first.OperationID != operationID || second.OperationID != operationID || second != first {
		t.Fatalf("UUID case changed reservation identity: first=%#v second=%#v", first, second)
	}
	var attemptCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM inventory_reservation_attempts WHERE id=$1`, operationID).Scan(&attemptCount); err != nil {
		t.Fatal(err)
	}
	if attemptCount != 1 {
		t.Fatalf("canonical and noncanonical UUID created %d attempts", attemptCount)
	}
}

func TestPostgresInventoryOperationConflictAndCrossOrderIsolation(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	orderA := createPricedInventoryOrder(t, ctx, pool, store, "SKU-CROSS-A", 1)
	orderB := createPricedInventoryOrder(t, ctx, pool, store, "SKU-CROSS-B", 1)
	if _, err := repository.SetStock(ctx, "SKU-CROSS-A", 5); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.SetStock(ctx, "SKU-CROSS-B", 5); err != nil {
		t.Fatal(err)
	}
	operationID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.Reserve(ctx, operationID, orderA,
		[]domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-CROSS-A", Quantity: 1}}); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.Reserve(ctx, operationID, orderB,
		[]domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-CROSS-B", Quantity: 1}}); !errors.Is(err, postgres.ErrInventoryOperationConflict) {
		t.Fatalf("cross-order operation reuse error=%v, want conflict", err)
	}
	stockA, err := repository.GetStock(ctx, "SKU-CROSS-A")
	if err != nil {
		t.Fatal(err)
	}
	stockB, err := repository.GetStock(ctx, "SKU-CROSS-B")
	if err != nil {
		t.Fatal(err)
	}
	if stockA.AvailableQuantity != 4 || stockA.ReservedQuantity != 1 ||
		stockB.AvailableQuantity != 5 || stockB.ReservedQuantity != 0 {
		t.Fatalf("cross-order reservation changed wrong stock: A=%#v B=%#v", stockA, stockB)
	}
}

func TestPostgresInventorySuccessFinalizationIsAtomic(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-INVENTORY-FINAL-SUCCESS", 2)
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	if _, err := repository.SetStock(ctx, "SKU-INVENTORY-FINAL-SUCCESS", 10); err != nil {
		t.Fatal(err)
	}
	claim := newPricingCompletedClaim(t, pool, "inventory-success", orderID, "SKU-INVENTORY-FINAL-SUCCESS", 2)
	inbox := postgres.NewInbox(pool, 3*time.Second)
	var pricingData domain.PricingCompletedData
	if err := json.Unmarshal(claim.Event.Data, &pricingData); err != nil {
		t.Fatal(err)
	}
	result, err := repository.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
		pricingData.PricingResultID, pricingData.Currency, pricingData.TotalPaise,
		[]domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-INVENTORY-FINAL-SUCCESS", Quantity: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != domain.InventoryOutcomeSucceeded {
		t.Fatalf("reservation outcome=%#v", result)
	}
	if err := inbox.Complete(ctx, claim, func(txCtx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return repository.FinalizeSuccessTx(txCtx, tx, claim, claim.Event.ID)
	}); err != nil {
		t.Fatal(err)
	}
	var state string
	var version int64
	var failureCode string
	if err := pool.QueryRow(ctx, `SELECT state,aggregate_version,COALESCE(failure_code,'') FROM orders WHERE id=$1`, orderID).
		Scan(&state, &version, &failureCode); err != nil {
		t.Fatal(err)
	}
	if state != "CONFIRMED" || version != 5 || failureCode != "" {
		t.Fatalf("success lifecycle=%s/%d failure=%q", state, version, failureCode)
	}
	var eventCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_type='inventory.reserved' AND aggregate_version=5`, orderID).
		Scan(&eventCount); err != nil {
		t.Fatal(err)
	}
	if eventCount != 1 {
		t.Fatalf("inventory.reserved event count=%d", eventCount)
	}
	var inboxStatus string
	if err := pool.QueryRow(ctx, `SELECT status FROM processed_messages WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID).
		Scan(&inboxStatus); err != nil {
		t.Fatal(err)
	}
	if inboxStatus != "COMPLETED" {
		t.Fatalf("inventory inbox status=%s", inboxStatus)
	}
	recovered, found, err := repository.GetReservationResult(ctx, claim.Event.ID, orderID,
		pricingData.PricingResultID, pricingData.Currency, pricingData.TotalPaise)
	if err != nil {
		t.Fatal(err)
	}
	if !found || recovered.Outcome != domain.InventoryOutcomeSucceeded {
		t.Fatalf("recovered success after CONFIRMED: found=%v result=%#v", found, recovered)
	}
}

func TestPostgresInventoryFailureFinalizationIsAtomic(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-INVENTORY-FINAL-FAILURE", 4)
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	if _, err := repository.SetStock(ctx, "SKU-INVENTORY-FINAL-FAILURE", 1); err != nil {
		t.Fatal(err)
	}
	claim := newPricingCompletedClaim(t, pool, "inventory-failure", orderID, "SKU-INVENTORY-FINAL-FAILURE", 4)
	inbox := postgres.NewInbox(pool, 3*time.Second)
	var pricingData domain.PricingCompletedData
	if err := json.Unmarshal(claim.Event.Data, &pricingData); err != nil {
		t.Fatal(err)
	}
	result, err := repository.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
		pricingData.PricingResultID, pricingData.Currency, pricingData.TotalPaise,
		[]domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-INVENTORY-FINAL-FAILURE", Quantity: 4}})
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != domain.InventoryOutcomeInsufficientStock {
		t.Fatalf("reservation outcome=%#v", result)
	}
	if err := inbox.Fail(ctx, claim, errors.New(domain.InventoryFailureInsufficientStock), func(txCtx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return repository.FinalizeFailureTx(txCtx, tx, claim, claim.Event.ID)
	}); err != nil {
		t.Fatal(err)
	}
	var state string
	var version int64
	var failureCode string
	if err := pool.QueryRow(ctx, `SELECT state,aggregate_version,COALESCE(failure_code,'') FROM orders WHERE id=$1`, orderID).
		Scan(&state, &version, &failureCode); err != nil {
		t.Fatal(err)
	}
	if state != "FAILED" || version != 4 || failureCode != domain.InventoryFailureInsufficientStock {
		t.Fatalf("failure lifecycle=%s/%d failure=%q", state, version, failureCode)
	}
	var eventCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_type='inventory.failed' AND aggregate_version=4`, orderID).
		Scan(&eventCount); err != nil {
		t.Fatal(err)
	}
	if eventCount != 1 {
		t.Fatalf("inventory.failed event count=%d", eventCount)
	}
	var inboxStatus string
	if err := pool.QueryRow(ctx, `SELECT status FROM processed_messages WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID).
		Scan(&inboxStatus); err != nil {
		t.Fatal(err)
	}
	if inboxStatus != "FAILED" {
		t.Fatalf("inventory inbox status=%s", inboxStatus)
	}
	recovered, found, err := repository.GetReservationResult(ctx, claim.Event.ID, orderID,
		pricingData.PricingResultID, pricingData.Currency, pricingData.TotalPaise)
	if err != nil {
		t.Fatal(err)
	}
	if !found || recovered.Outcome != domain.InventoryOutcomeInsufficientStock {
		t.Fatalf("recovered failure after FAILED: found=%v result=%#v", found, recovered)
	}
}

func TestPostgresInventoryCompleteIdentityRecoveryRejectsMismatch(t *testing.T) {
	t.Run("different pricing result", func(t *testing.T) {
		pool, store := testPostgresStore(t)
		ctx := context.Background()
		orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-RECOVERY-RESULT", 2)
		repository := postgres.NewInventoryRepository(pool, 3*time.Second)
		if _, err := repository.SetStock(ctx, "SKU-RECOVERY-RESULT", 10); err != nil {
			t.Fatal(err)
		}
		claim := newPricingCompletedClaim(t, pool, "recovery-result", orderID, "SKU-RECOVERY-RESULT", 2)
		var data domain.PricingCompletedData
		if err := json.Unmarshal(claim.Event.Data, &data); err != nil {
			t.Fatal(err)
		}
		items := []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-RECOVERY-RESULT", Quantity: 2}}
		if _, err := repository.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
			data.PricingResultID, data.Currency, data.TotalPaise, items); err != nil {
			t.Fatal(err)
		}
		otherResultID, err := domain.NewID()
		if err != nil {
			t.Fatal(err)
		}
		otherAttemptID, err := domain.NewID()
		if err != nil {
			t.Fatal(err)
		}
		otherSourceID, err := domain.NewID()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO pricing_attempts
			(id,order_id,source_message_id,request_hash,idempotency_key,status,catalog_version)
			VALUES($1,$2,$3,$4,$5,'SUCCEEDED','inventory-test-other')`,
			otherAttemptID, orderID, otherSourceID, make([]byte, 32),
			"inventory-test-other:"+otherAttemptID); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO pricing_results
			(id,order_id,pricing_attempt_id,quote_id,currency,catalog_version,total_paise)
			VALUES($1,$2,$3,$4,'INR','inventory-test-other',$5)`,
			otherResultID, orderID, otherAttemptID,
			"quote-other-"+otherResultID, data.TotalPaise); err != nil {
			t.Fatal(err)
		}
		if _, _, err := repository.GetReservationResult(ctx, claim.Event.ID, orderID,
			otherResultID, data.Currency, data.TotalPaise); !errors.Is(err, postgres.ErrInventoryOperationConflict) &&
			!errors.Is(err, postgres.ErrInventoryPricingConflict) {
			t.Fatalf("different pricing result error=%v", err)
		}
	})

	t.Run("mismatched currency or total", func(t *testing.T) {
		pool, store := testPostgresStore(t)
		ctx := context.Background()
		orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-RECOVERY-TOTAL", 2)
		repository := postgres.NewInventoryRepository(pool, 3*time.Second)
		if _, err := repository.SetStock(ctx, "SKU-RECOVERY-TOTAL", 10); err != nil {
			t.Fatal(err)
		}
		claim := newPricingCompletedClaim(t, pool, "recovery-total", orderID, "SKU-RECOVERY-TOTAL", 2)
		var data domain.PricingCompletedData
		if err := json.Unmarshal(claim.Event.Data, &data); err != nil {
			t.Fatal(err)
		}
		items := []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-RECOVERY-TOTAL", Quantity: 2}}
		if _, err := repository.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
			data.PricingResultID, data.Currency, data.TotalPaise, items); err != nil {
			t.Fatal(err)
		}
		if _, _, err := repository.GetReservationResult(ctx, claim.Event.ID, orderID,
			data.PricingResultID, "USD", data.TotalPaise); !errors.Is(err, postgres.ErrInventoryPricingConflict) {
			t.Fatalf("mismatched currency error=%v", err)
		}
		if _, _, err := repository.GetReservationResult(ctx, claim.Event.ID, orderID,
			data.PricingResultID, data.Currency, data.TotalPaise+1); !errors.Is(err, postgres.ErrInventoryPricingConflict) &&
			!errors.Is(err, postgres.ErrInventoryOperationConflict) {
			t.Fatalf("mismatched total error=%v", err)
		}
	})

	t.Run("mismatched canonical items", func(t *testing.T) {
		pool, store := testPostgresStore(t)
		ctx := context.Background()
		orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-RECOVERY-ITEMS", 2)
		repository := postgres.NewInventoryRepository(pool, 3*time.Second)
		if _, err := repository.SetStock(ctx, "SKU-RECOVERY-ITEMS", 10); err != nil {
			t.Fatal(err)
		}
		claim := newPricingCompletedClaim(t, pool, "recovery-items", orderID, "SKU-RECOVERY-ITEMS", 2)
		var data domain.PricingCompletedData
		if err := json.Unmarshal(claim.Event.Data, &data); err != nil {
			t.Fatal(err)
		}
		items := []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-RECOVERY-ITEMS", Quantity: 2}}
		if _, err := repository.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
			data.PricingResultID, data.Currency, data.TotalPaise, items); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `UPDATE order_items SET quantity=3 WHERE order_id=$1 AND line_number=1`, orderID); err != nil {
			t.Fatal(err)
		}
		if _, _, err := repository.GetReservationResult(ctx, claim.Event.ID, orderID,
			data.PricingResultID, data.Currency, data.TotalPaise); !errors.Is(err, postgres.ErrInventoryOperationConflict) {
			t.Fatalf("mismatched canonical items error=%v", err)
		}
	})

	t.Run("unknown persisted outcome", func(t *testing.T) {
		pool, store := testPostgresStore(t)
		ctx := context.Background()
		orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-RECOVERY-OUTCOME", 2)
		repository := postgres.NewInventoryRepository(pool, 3*time.Second)
		if _, err := repository.SetStock(ctx, "SKU-RECOVERY-OUTCOME", 10); err != nil {
			t.Fatal(err)
		}
		claim := newPricingCompletedClaim(t, pool, "recovery-outcome", orderID, "SKU-RECOVERY-OUTCOME", 2)
		var data domain.PricingCompletedData
		if err := json.Unmarshal(claim.Event.Data, &data); err != nil {
			t.Fatal(err)
		}
		items := []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-RECOVERY-OUTCOME", Quantity: 2}}
		if _, err := repository.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
			data.PricingResultID, data.Currency, data.TotalPaise, items); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `
			ALTER TABLE inventory_reservation_attempts
			DROP CONSTRAINT inventory_reservation_attempts_outcome_check,
			DROP CONSTRAINT inventory_reservation_attempts_check`); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx,
			`UPDATE inventory_reservation_attempts SET outcome='UNKNOWN' WHERE id=$1`,
			claim.Event.ID); err != nil {
			t.Fatal(err)
		}
		if _, _, err := repository.GetReservationResult(ctx, claim.Event.ID, orderID,
			data.PricingResultID, data.Currency, data.TotalPaise); !errors.Is(err, postgres.ErrInventoryOperationConflict) {
			t.Fatalf("unknown outcome error=%v", err)
		}
	})

	t.Run("operation ID does not identify a persisted reservation", func(t *testing.T) {
		pool, store := testPostgresStore(t)
		ctx := context.Background()
		orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-RECOVERY-IDENTITY", 2)
		repository := postgres.NewInventoryRepository(pool, 3*time.Second)
		claim := newPricingCompletedClaim(t, pool, "recovery-identity", orderID, "SKU-RECOVERY-IDENTITY", 2)
		var data domain.PricingCompletedData
		if err := json.Unmarshal(claim.Event.Data, &data); err != nil {
			t.Fatal(err)
		}
		if _, err := repository.SetStock(ctx, "SKU-RECOVERY-IDENTITY", 10); err != nil {
			t.Fatal(err)
		}
		items := []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-RECOVERY-IDENTITY", Quantity: 2}}
		if _, err := repository.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
			data.PricingResultID, data.Currency, data.TotalPaise, items); err != nil {
			t.Fatal(err)
		}
		if _, found, err := repository.GetReservationResult(ctx, "57afcf98-7c9e-4b09-b1d0-0f5b587344ae", orderID,
			data.PricingResultID, data.Currency, data.TotalPaise); err != nil || found {
			t.Fatalf("unknown operation ID: found=%v err=%v", found, err)
		}
	})

	t.Run("matching operation with mismatched order ID conflicts", func(t *testing.T) {
		pool, store := testPostgresStore(t)
		ctx := context.Background()
		orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-RECOVERY-ORDER-IDENTITY", 2)
		repository := postgres.NewInventoryRepository(pool, 3*time.Second)
		claim := newPricingCompletedClaim(t, pool, "recovery-order-identity", orderID, "SKU-RECOVERY-ORDER-IDENTITY", 2)
		var data domain.PricingCompletedData
		if err := json.Unmarshal(claim.Event.Data, &data); err != nil {
			t.Fatal(err)
		}
		if _, err := repository.SetStock(ctx, "SKU-RECOVERY-ORDER-IDENTITY", 10); err != nil {
			t.Fatal(err)
		}
		items := []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-RECOVERY-ORDER-IDENTITY", Quantity: 2}}
		if _, err := repository.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
			data.PricingResultID, data.Currency, data.TotalPaise, items); err != nil {
			t.Fatal(err)
		}
		otherOrderID, err := domain.NewID()
		if err != nil {
			t.Fatal(err)
		}
		if _, found, err := repository.GetReservationResult(ctx, claim.Event.ID, otherOrderID,
			data.PricingResultID, data.Currency, data.TotalPaise); found ||
			!errors.Is(err, postgres.ErrInventoryOperationConflict) {
			t.Fatalf("mismatched order identity: found=%v err=%v", found, err)
		}
	})
}

func TestPostgresInventoryCrashAfterFinalizationBeforeInboxCompletionIsIdempotent(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-INVENTORY-CRASH-FINALIZE", 2)
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	if _, err := repository.SetStock(ctx, "SKU-INVENTORY-CRASH-FINALIZE", 10); err != nil {
		t.Fatal(err)
	}
	claim := newPricingCompletedClaim(t, pool, "inventory-crash-finalize", orderID, "SKU-INVENTORY-CRASH-FINALIZE", 2)
	inbox := postgres.NewInbox(pool, 3*time.Second)
	var pricingData domain.PricingCompletedData
	if err := json.Unmarshal(claim.Event.Data, &pricingData); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
		pricingData.PricingResultID, pricingData.Currency, pricingData.TotalPaise,
		[]domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-INVENTORY-CRASH-FINALIZE", Quantity: 2}}); err != nil {
		t.Fatal(err)
	}

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := repository.FinalizeSuccessTx(ctx, tx, claim, claim.Event.ID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE processed_messages SET lease_expires_at=now()-interval '1 second' WHERE consumer_name=$1 AND message_id=$2`, claim.ConsumerName, claim.MessageID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := inbox.Claim(ctx, claim.ConsumerName, 1, time.Minute)
	if err != nil || len(reclaimed) != 1 {
		t.Fatalf("reclaim crash after finalization: claims=%d err=%v", len(reclaimed), err)
	}
	if err := inbox.Complete(ctx, reclaimed[0], func(txCtx context.Context, tx pgx.Tx, _ domain.EventEnvelope) error {
		return repository.FinalizeSuccessTx(txCtx, tx, reclaimed[0], reclaimed[0].Event.ID)
	}); err != nil {
		t.Fatal(err)
	}
	var eventCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND event_type='inventory.reserved'`, orderID).
		Scan(&eventCount); err != nil {
		t.Fatal(err)
	}
	if eventCount != 1 {
		t.Fatalf("crash recovery duplicated inventory.reserved: %d", eventCount)
	}
}

func TestPostgresInventoryCrashAfterReservationBeforeFinalizationIsIdempotent(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-INVENTORY-CRASH-RESERVE", 2)
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	if _, err := repository.SetStock(ctx, "SKU-INVENTORY-CRASH-RESERVE", 10); err != nil {
		t.Fatal(err)
	}
	claim := newPricingCompletedClaim(t, pool, "inventory-crash-reserve", orderID, "SKU-INVENTORY-CRASH-RESERVE", 2)
	items := []domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-INVENTORY-CRASH-RESERVE", Quantity: 2}}
	var pricingData domain.PricingCompletedData
	if err := json.Unmarshal(claim.Event.Data, &pricingData); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
		pricingData.PricingResultID, pricingData.Currency, pricingData.TotalPaise, items); err != nil {
		t.Fatal(err)
	}
	duplicate, err := repository.ReservePricingCompleted(ctx, claim.Event.ID, orderID,
		pricingData.PricingResultID, pricingData.Currency, pricingData.TotalPaise, items)
	if err != nil {
		t.Fatal(err)
	}
	if duplicate.Outcome != domain.InventoryOutcomeSucceeded {
		t.Fatalf("crash recovery changed reservation outcome: %#v", duplicate)
	}
	stock, err := repository.GetStock(ctx, "SKU-INVENTORY-CRASH-RESERVE")
	if err != nil {
		t.Fatal(err)
	}
	if stock.AvailableQuantity != 8 || stock.ReservedQuantity != 2 {
		t.Fatalf("crash after reservation duplicated stock change: %#v", stock)
	}
}

func TestPostgresInventoryStaleDispositionIsRejected(t *testing.T) {
	pool, inbox, _, claim := newPricingClaim(t, "SKU-INVENTORY-STALE-DISPOSITION")
	if _, err := pool.Exec(context.Background(), `
		UPDATE processed_messages
		SET lease_expires_at=now()-interval '1 second'
		WHERE consumer_name=$1 AND message_id=$2`,
		claim.ConsumerName, claim.MessageID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := inbox.Claim(context.Background(), claim.ConsumerName, 1, time.Minute)
	if err != nil || len(reclaimed) != 1 {
		t.Fatalf("reclaim stale inventory event: claims=%d err=%v", len(reclaimed), err)
	}
	err = inbox.RecordInventoryDisposition(context.Background(), claim,
		postgres.DispositionInvalidPricingCompleted, "stale disposition test")
	if !errors.Is(err, postgres.ErrClaimLost) {
		t.Fatalf("stale inventory disposition error=%v, want ErrClaimLost", err)
	}
	var dispositionCount int
	if err := pool.QueryRow(context.Background(), `
		SELECT count(*) FROM consumer_dispositions
		WHERE consumer_name=$1 AND message_id=$2`,
		claim.ConsumerName, claim.MessageID).Scan(&dispositionCount); err != nil {
		t.Fatal(err)
	}
	if dispositionCount != 0 {
		t.Fatalf("stale disposition created %d rows", dispositionCount)
	}
	var status string
	if err := pool.QueryRow(context.Background(), `
		SELECT status FROM processed_messages
		WHERE consumer_name=$1 AND message_id=$2`,
		claim.ConsumerName, claim.MessageID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "PROCESSING" {
		t.Fatalf("stale disposition changed reclaimed inbox status=%s", status)
	}
}

func TestPostgresInventoryLoadPricingCompletedRejectsMismatches(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-INVENTORY-MISMATCH", 2)
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	if _, err := repository.LoadPricingCompleted(ctx, orderID,
		"57afcf98-7c9e-4b09-b1d0-0f5b587344ae", "INR", 200); !errors.Is(err, postgres.ErrInventoryPricingConflict) &&
		!errors.Is(err, postgres.ErrNotFound) {
		t.Fatalf("missing pricing result error=%v", err)
	}
}

func newPricingCompletedClaim(t *testing.T, pool *pgxpool.Pool, consumerKey, orderID, sku string, quantity int64) postgres.InboxClaim {
	t.Helper()
	eventID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	correlationID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	pricingResultID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(domain.PricingCompletedData{
		OrderID: orderID, PricingResultID: pricingResultID,
		Currency: "INR", TotalPaise: quantity * 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	attemptID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	requestHash := make([]byte, 32)
	for index := range requestHash {
		requestHash[index] = byte(index)
	}
	if _, err := pool.Exec(context.Background(), `
		INSERT INTO pricing_attempts
		(id,order_id,source_message_id,request_hash,idempotency_key,status,catalog_version)
		VALUES($1,$2,$3,$4,$5,'SUCCEEDED','inventory-test')`,
		attemptID, orderID, eventID, requestHash,
		"inventory-test:"+attemptID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `
		INSERT INTO pricing_results
		(id,order_id,pricing_attempt_id,quote_id,currency,catalog_version,total_paise)
		VALUES($1,$2,$3,$4,'INR','inventory-test',$5)`,
		pricingResultID, orderID, attemptID,
		"quote-inventory-"+pricingResultID, quantity*100); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `
		INSERT INTO pricing_result_lines
		(pricing_result_id,order_id,line_number,sku,quantity,unit_price_paise,line_total_paise)
		VALUES($1,$2,1,$3,$4,100,$5)`,
		pricingResultID, orderID, sku, quantity, quantity*100); err != nil {
		t.Fatal(err)
	}
	event := domain.EventEnvelope{
		ID: eventID, Type: domain.EventPricingCompleted, SchemaVersion: 1,
		OccurredAt: time.Now().UTC(), CorrelationID: correlationID,
		CausationID: nil,
		Aggregate:   domain.EventAggregate{Type: "order", ID: orderID, Version: 3},
		Data:        data,
	}
	raw, err := eventcontract.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	inbox := postgres.NewInbox(pool, 3*time.Second)
	if _, err := inbox.Receive(context.Background(), "inventory-worker-test", raw); err != nil {
		t.Fatal(err)
	}
	claims, err := inbox.Claim(context.Background(), "inventory-worker-test", 1, time.Minute)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claim pricing.completed: claims=%d err=%v", len(claims), err)
	}
	return claims[0]
}

func TestPostgresInventoryTransactionRollbackOnPersistenceFailure(t *testing.T) {
	pool, store := testPostgresStore(t)
	ctx := context.Background()
	repository := postgres.NewInventoryRepository(pool, 3*time.Second)
	orderID := createPricedInventoryOrder(t, ctx, pool, store, "SKU-ROLLBACK-INVENTORY", 2)
	if _, err := repository.SetStock(ctx, "SKU-ROLLBACK-INVENTORY", 10); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE FUNCTION reject_inventory_reservation_line() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'forced inventory line persistence failure'; END $$;
		CREATE TRIGGER reject_inventory_reservation_line BEFORE INSERT ON inventory_reservation_lines
		FOR EACH ROW EXECUTE FUNCTION reject_inventory_reservation_line()`); err != nil {
		t.Fatal(err)
	}
	operationID, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.Reserve(ctx, operationID, orderID,
		[]domain.InventoryReservationItem{{LineNumber: 1, SKU: "SKU-ROLLBACK-INVENTORY", Quantity: 2}}); err == nil {
		t.Fatal("expected injected inventory persistence failure")
	}
	stock, err := repository.GetStock(ctx, "SKU-ROLLBACK-INVENTORY")
	if err != nil {
		t.Fatal(err)
	}
	if stock.AvailableQuantity != 10 || stock.ReservedQuantity != 0 {
		t.Fatalf("failed transaction partially changed stock: %#v", stock)
	}
	var attemptCount, lineCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM inventory_reservation_attempts WHERE id=$1`, operationID).Scan(&attemptCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM inventory_reservation_lines WHERE attempt_id=$1`, operationID).Scan(&lineCount); err != nil {
		t.Fatal(err)
	}
	if attemptCount != 0 || lineCount != 0 {
		t.Fatalf("failed transaction persisted inventory rows: attempts=%d lines=%d", attemptCount, lineCount)
	}
}

func createPricedInventoryOrder(t *testing.T, ctx context.Context, pool *pgxpool.Pool, store *postgres.Store, sku string, quantity int64) string {
	t.Helper()
	return createPricedInventoryOrderWithItems(t, ctx, pool, store, []domain.CreateOrderItem{{SKU: sku, Quantity: quantity}})
}

func createPricedInventoryOrderWithItems(t *testing.T, ctx context.Context, pool *pgxpool.Pool, store *postgres.Store, items []domain.CreateOrderItem) string {
	t.Helper()
	request := domain.CreateOrder{Currency: "INR", Items: items}
	hash, err := postgres.RequestHash(request)
	if err != nil {
		t.Fatal(err)
	}
	key, err := domain.NewID()
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := store.AcceptOrder(ctx, "inventory-"+key, request, hash)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE orders SET state='PRICED',aggregate_version=3 WHERE id=$1`, accepted.OrderID); err != nil {
		t.Fatal(err)
	}
	return accepted.OrderID
}
