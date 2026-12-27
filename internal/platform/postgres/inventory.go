package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/eventcontract"
)

var (
	ErrInvalidInventoryReservation = errors.New("invalid inventory reservation")
	ErrInventoryOperationConflict  = errors.New("inventory reservation operation conflicts with its durable record")
	ErrInventoryOrderConflict      = errors.New("order state or version conflicts with inventory reservation")
	ErrInventoryItemConflict       = errors.New("inventory reservation items conflict with persisted order items")
	ErrInventoryStockConflict      = errors.New("inventory stock state conflicts with reservation")
	ErrInventoryAttemptInProgress  = errors.New("inventory reservation attempt is already in progress")
)

type inventoryStockSnapshot struct {
	available int64
	reserved  int64
	found     bool
}

type InventoryRepository struct {
	pool         *pgxpool.Pool
	queryTimeout time.Duration
}

func NewInventoryRepository(pool *pgxpool.Pool, queryTimeout time.Duration) *InventoryRepository {
	return &InventoryRepository{pool: pool, queryTimeout: queryTimeout}
}

func (r *InventoryRepository) SetStock(ctx context.Context, sku string, availableQuantity int64) (domain.InventoryStock, error) {
	if strings.TrimSpace(sku) == "" || len(sku) > 100 || strings.TrimSpace(sku) != sku {
		return domain.InventoryStock{}, ErrInvalidInventoryReservation
	}
	if availableQuantity < 0 {
		return domain.InventoryStock{}, ErrInvalidInventoryReservation
	}
	ctx, cancel := boundedContext(ctx, r.queryTimeout)
	defer cancel()
	var stock domain.InventoryStock
	err := r.pool.QueryRow(ctx, `
		INSERT INTO inventory_stock(sku,available_quantity,reserved_quantity)
		VALUES($1,$2,0)
		ON CONFLICT(sku) DO UPDATE SET
			available_quantity=EXCLUDED.available_quantity,
			updated_at=now()
		RETURNING sku,available_quantity,reserved_quantity`,
		sku, availableQuantity).Scan(&stock.SKU, &stock.AvailableQuantity, &stock.ReservedQuantity)
	if err != nil {
		return domain.InventoryStock{}, fmt.Errorf("set inventory stock: %w", err)
	}
	return stock, nil
}

func (r *InventoryRepository) GetStock(ctx context.Context, sku string) (domain.InventoryStock, error) {
	if strings.TrimSpace(sku) == "" || len(sku) > 100 || strings.TrimSpace(sku) != sku {
		return domain.InventoryStock{}, ErrInvalidInventoryReservation
	}
	ctx, cancel := boundedContext(ctx, r.queryTimeout)
	defer cancel()
	var stock domain.InventoryStock
	err := r.pool.QueryRow(ctx, `
		SELECT sku,available_quantity,reserved_quantity
		FROM inventory_stock WHERE sku=$1`, sku).
		Scan(&stock.SKU, &stock.AvailableQuantity, &stock.ReservedQuantity)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.InventoryStock{}, ErrNotFound
	}
	if err != nil {
		return domain.InventoryStock{}, fmt.Errorf("get inventory stock: %w", err)
	}
	return stock, nil
}

func (r *InventoryRepository) GetReservationResult(ctx context.Context, operationID, orderID, pricingResultID, currency string, totalPaise int64) (domain.InventoryReservationResult, bool, error) {
	operationID = canonicalInventoryUUID(operationID)
	orderID = canonicalInventoryUUID(orderID)
	pricingResultID = canonicalInventoryUUID(pricingResultID)
	if !validInventoryUUID(operationID) || !validInventoryUUID(orderID) {
		return domain.InventoryReservationResult{}, false, ErrInvalidInventoryReservation
	}
	if !validInventoryUUID(pricingResultID) || currency != "INR" || totalPaise <= 0 {
		return domain.InventoryReservationResult{}, false, ErrInventoryPricingConflict
	}
	ctx, cancel := boundedContext(ctx, r.queryTimeout)
	defer cancel()
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.InventoryReservationResult{}, false, fmt.Errorf("begin inventory result lookup: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	var persistedOrderID, outcome, failureCode string
	var requestHash []byte
	var persistedIdentityHash []byte
	var persistedPricingResultID, persistedCurrency string
	var persistedIdentityTotal int64
	err = tx.QueryRow(ctx, `
		SELECT order_id::text,request_hash,COALESCE(pricing_result_id::text,''),
		       COALESCE(currency,''),COALESCE(total_paise,0),identity_hash,
		       outcome,COALESCE(failure_code,'')
		FROM inventory_reservation_attempts
		WHERE id=$1 FOR SHARE`, operationID).
		Scan(&persistedOrderID, &requestHash, &persistedPricingResultID,
			&persistedCurrency, &persistedIdentityTotal, &persistedIdentityHash,
			&outcome, &failureCode)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.InventoryReservationResult{}, false, nil
	}
	if err != nil {
		return domain.InventoryReservationResult{}, false, fmt.Errorf("load inventory reservation result: %w", err)
	}
	if persistedOrderID != orderID {
		return domain.InventoryReservationResult{}, false, ErrInventoryOperationConflict
	}

	var pricingCurrency string
	var pricingTotal int64
	err = tx.QueryRow(ctx, `
		SELECT currency,total_paise
		FROM pricing_results
		WHERE id=$1 AND order_id=$2`, pricingResultID, orderID).
		Scan(&pricingCurrency, &pricingTotal)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.InventoryReservationResult{}, false, ErrInventoryPricingConflict
	}
	if err != nil {
		return domain.InventoryReservationResult{}, false, fmt.Errorf("load persisted pricing result for reservation recovery: %w", err)
	}
	if pricingCurrency != currency || pricingTotal != totalPaise {
		return domain.InventoryReservationResult{}, false, ErrInventoryPricingConflict
	}

	rows, err := tx.Query(ctx, `
		SELECT line_number,sku,quantity
		FROM order_items
		WHERE order_id=$1
		ORDER BY line_number`, orderID)
	if err != nil {
		return domain.InventoryReservationResult{}, false, fmt.Errorf("load order items for reservation recovery: %w", err)
	}
	items := make([]domain.InventoryReservationItem, 0)
	for rows.Next() {
		var item domain.InventoryReservationItem
		if err := rows.Scan(&item.LineNumber, &item.SKU, &item.Quantity); err != nil {
			rows.Close()
			return domain.InventoryReservationResult{}, false, fmt.Errorf("scan order item for reservation recovery: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return domain.InventoryReservationResult{}, false, fmt.Errorf("read order items for reservation recovery: %w", err)
	}
	rows.Close()
	wantHash, err := inventoryRequestHash(orderID, items)
	if err != nil {
		return domain.InventoryReservationResult{}, false, err
	}
	if !equalBytes(requestHash, wantHash) {
		return domain.InventoryReservationResult{}, false, ErrInventoryOperationConflict
	}
	if persistedPricingResultID != pricingResultID ||
		persistedCurrency != currency ||
		persistedIdentityTotal != totalPaise ||
		len(persistedIdentityHash) != 32 {
		return domain.InventoryReservationResult{}, false, ErrInventoryOperationConflict
	}
	wantIdentityHash, err := inventoryIdentityHash(operationID, orderID, pricingResultID, currency, totalPaise, items)
	if err != nil {
		return domain.InventoryReservationResult{}, false, err
	}
	if !equalBytes(persistedIdentityHash, wantIdentityHash) {
		return domain.InventoryReservationResult{}, false, ErrInventoryOperationConflict
	}
	if outcome != "PENDING" && outcome != "SUCCEEDED" && outcome != "INSUFFICIENT_STOCK" {
		return domain.InventoryReservationResult{}, false, ErrInventoryOperationConflict
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.InventoryReservationResult{}, false, fmt.Errorf("commit inventory result lookup: %w", err)
	}
	result := domain.InventoryReservationResult{
		OperationID: operationID,
		OrderID:     persistedOrderID,
		Outcome:     outcome,
		FailureCode: failureCode,
	}
	if outcome == "INSUFFICIENT_STOCK" {
		result.Outcome = domain.InventoryOutcomeInsufficientStock
		result.FailureCode = domain.InventoryFailureInsufficientStock
	} else if outcome == "SUCCEEDED" {
		result.Outcome = domain.InventoryOutcomeSucceeded
		result.FailureCode = ""
	} else if outcome == "PENDING" {
		result.Outcome = "PENDING"
		result.FailureCode = ""
	}
	return result, true, nil
}

var (
	ErrInventoryPricingConflict = errors.New("pricing completed data conflicts with persisted pricing or order state")
)

func (r *InventoryRepository) LoadPricingCompleted(ctx context.Context, orderID, pricingResultID, currency string, totalPaise int64) ([]domain.InventoryReservationItem, error) {
	orderID = canonicalInventoryUUID(orderID)
	pricingResultID = canonicalInventoryUUID(pricingResultID)
	if !validInventoryUUID(orderID) || !validInventoryUUID(pricingResultID) ||
		currency != "INR" || totalPaise <= 0 {
		return nil, ErrInventoryPricingConflict
	}
	ctx, cancel := boundedContext(ctx, r.queryTimeout)
	defer cancel()
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("begin pricing completed validation: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	var state, orderCurrency string
	var version int64
	err = tx.QueryRow(ctx, `SELECT state,currency,aggregate_version FROM orders WHERE id=$1 FOR UPDATE`, orderID).
		Scan(&state, &orderCurrency, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lock order for inventory pricing validation: %w", err)
	}
	if state != "PRICED" || version != 3 || orderCurrency != "INR" {
		return nil, ErrInventoryOrderConflict
	}

	var persistedCurrency, catalogVersion string
	var persistedTotal int64
	err = tx.QueryRow(ctx, `
		SELECT currency,catalog_version,total_paise
		FROM pricing_results
		WHERE id=$1 AND order_id=$2`,
		pricingResultID, orderID).
		Scan(&persistedCurrency, &catalogVersion, &persistedTotal)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrInventoryPricingConflict
	}
	if err != nil {
		return nil, fmt.Errorf("load pricing result for inventory: %w", err)
	}
	if persistedCurrency != currency || persistedTotal != totalPaise || catalogVersion == "" {
		return nil, ErrInventoryPricingConflict
	}

	itemRows, err := tx.Query(ctx, `
		SELECT line_number,sku,quantity
		FROM order_items WHERE order_id=$1
		ORDER BY line_number`, orderID)
	if err != nil {
		return nil, fmt.Errorf("load order items for inventory: %w", err)
	}
	var items []domain.InventoryReservationItem
	for itemRows.Next() {
		var item domain.InventoryReservationItem
		if err := itemRows.Scan(&item.LineNumber, &item.SKU, &item.Quantity); err != nil {
			itemRows.Close()
			return nil, fmt.Errorf("scan order item for inventory: %w", err)
		}
		items = append(items, item)
	}
	if err := itemRows.Err(); err != nil {
		itemRows.Close()
		return nil, fmt.Errorf("read order items for inventory: %w", err)
	}
	itemRows.Close()
	if len(items) == 0 || len(items) > 100 {
		return nil, ErrInventoryPricingConflict
	}

	lineRows, err := tx.Query(ctx, `
		SELECT line_number,sku,quantity,unit_price_paise,line_total_paise
		FROM pricing_result_lines
		WHERE pricing_result_id=$1 AND order_id=$2
		ORDER BY line_number`, pricingResultID, orderID)
	if err != nil {
		return nil, fmt.Errorf("load pricing result lines for inventory: %w", err)
	}
	var lineCount int
	var lineTotal int64
	index := 0
	for lineRows.Next() {
		var lineNumber int64
		var sku string
		var quantity, unitPrice, lineTotalPaise int64
		if err := lineRows.Scan(&lineNumber, &sku, &quantity, &unitPrice, &lineTotalPaise); err != nil {
			lineRows.Close()
			return nil, fmt.Errorf("scan pricing result line for inventory: %w", err)
		}
		lineCount++
		if index >= len(items) || lineNumber != items[index].LineNumber ||
			sku != items[index].SKU || quantity != items[index].Quantity ||
			unitPrice <= 0 || lineTotalPaise <= 0 || unitPrice > math.MaxInt64/quantity ||
			unitPrice*quantity != lineTotalPaise ||
			lineTotal > math.MaxInt64-lineTotalPaise {
			lineRows.Close()
			return nil, ErrInventoryPricingConflict
		}
		lineTotal += lineTotalPaise
		index++
	}
	if err := lineRows.Err(); err != nil {
		lineRows.Close()
		return nil, fmt.Errorf("read pricing result lines for inventory: %w", err)
	}
	lineRows.Close()
	if lineCount != len(items) || index != len(items) || lineTotal != persistedTotal {
		return nil, ErrInventoryPricingConflict
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit pricing completed validation: %w", err)
	}
	return items, nil
}

func (r *InventoryRepository) FinalizeSuccessTx(ctx context.Context, tx pgx.Tx, claim InboxClaim, operationID string) error {
	operationID = canonicalInventoryUUID(operationID)
	if err := verifyClaimTx(ctx, tx, claim); err != nil {
		return err
	}
	if err := r.verifyTerminalIdentityTx(ctx, tx, claim, operationID); err != nil {
		return err
	}
	var attemptOrderID, outcome, failureCode, currency string
	var totalPaise int64
	err := tx.QueryRow(ctx, `
		SELECT order_id::text,outcome,COALESCE(failure_code,''),COALESCE(currency,''),COALESCE(total_paise,0)
		FROM inventory_reservation_attempts WHERE id=$1 FOR UPDATE`, operationID).
		Scan(&attemptOrderID, &outcome, &failureCode, &currency, &totalPaise)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrInventoryAttemptInProgress
	}
	if err != nil {
		return fmt.Errorf("lock inventory reservation outcome: %w", err)
	}
	if attemptOrderID != claim.Event.Aggregate.ID || outcome != "SUCCEEDED" || failureCode != "" {
		return ErrInventoryOperationConflict
	}

	var state, notificationEmail string
	var version int64
	err = tx.QueryRow(ctx, `SELECT state,aggregate_version,COALESCE(notification_email,'') FROM orders WHERE id=$1 FOR UPDATE`, attemptOrderID).
		Scan(&state, &version, &notificationEmail)
	if err != nil {
		return fmt.Errorf("lock order for inventory success: %w", err)
	}
	if state == "CONFIRMED" && version == 5 {
		return nil
	}
	if state != "PRICED" || version != 3 {
		return ErrInventoryOrderConflict
	}
	reservedTag, err := tx.Exec(ctx, `
		UPDATE orders SET state='INVENTORY_RESERVED',aggregate_version=4,updated_at=now()
		WHERE id=$1 AND state='PRICED' AND aggregate_version=3`, attemptOrderID)
	if err != nil {
		return fmt.Errorf("transition order to inventory reserved: %w", err)
	}
	if reservedTag.RowsAffected() != 1 {
		return ErrInventoryOrderConflict
	}
	confirmedTag, err := tx.Exec(ctx, `
		UPDATE orders SET state='CONFIRMED',aggregate_version=5,updated_at=now()
		WHERE id=$1 AND state='INVENTORY_RESERVED' AND aggregate_version=4`, attemptOrderID)
	if err != nil {
		return fmt.Errorf("transition order to confirmed: %w", err)
	}
	if confirmedTag.RowsAffected() != 1 {
		return ErrInventoryOrderConflict
	}
	eventID, err := domain.NewID()
	if err != nil {
		return fmt.Errorf("generate inventory.reserved event ID: %w", err)
	}
	event, err := inventoryEvent(claim.Event, eventID, domain.EventInventoryReserved, 5,
		domain.InventoryReservedData{
			OrderID:              attemptOrderID,
			ReservationAttemptID: operationID,
		})
	if err != nil {
		return err
	}
	payload, err := eventcontract.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode inventory.reserved event: %w", err)
	}
	if err := insertInventoryOutboxTx(ctx, tx, event, payload); err != nil {
		return err
	}
	if err := insertInventoryNotificationTx(
		ctx,
		tx,
		event,
		notificationEmail,
		domain.NotificationTypeOrderConfirmedEmail,
		domain.NotificationTemplateOrderConfirmed,
		domain.OrderConfirmedNotificationData{
			OrderID:              attemptOrderID,
			ReservationAttemptID: operationID,
			Currency:             currency,
			TotalPaise:           totalPaise,
		},
	); err != nil {
		return err
	}
	return nil
}

func (r *InventoryRepository) FinalizeFailureTx(ctx context.Context, tx pgx.Tx, claim InboxClaim, operationID string) error {
	operationID = canonicalInventoryUUID(operationID)
	if err := verifyClaimTx(ctx, tx, claim); err != nil {
		return err
	}
	if err := r.verifyTerminalIdentityTx(ctx, tx, claim, operationID); err != nil {
		return err
	}
	var attemptOrderID, outcome, failureCode string
	err := tx.QueryRow(ctx, `
		SELECT order_id::text,outcome,COALESCE(failure_code,'')
		FROM inventory_reservation_attempts WHERE id=$1 FOR UPDATE`, operationID).
		Scan(&attemptOrderID, &outcome, &failureCode)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrInventoryAttemptInProgress
	}
	if err != nil {
		return fmt.Errorf("lock inventory failure outcome: %w", err)
	}
	if attemptOrderID != claim.Event.Aggregate.ID || outcome != "INSUFFICIENT_STOCK" || failureCode != domain.InventoryFailureInsufficientStock {
		return ErrInventoryOperationConflict
	}

	var state, notificationEmail string
	var version int64
	err = tx.QueryRow(ctx, `SELECT state,aggregate_version,COALESCE(notification_email,'') FROM orders WHERE id=$1 FOR UPDATE`, attemptOrderID).
		Scan(&state, &version, &notificationEmail)
	if err != nil {
		return fmt.Errorf("lock order for inventory failure: %w", err)
	}
	if state == "FAILED" && version == 4 {
		return nil
	}
	if state != "PRICED" || version != 3 {
		return ErrInventoryOrderConflict
	}
	tag, err := tx.Exec(ctx, `
		UPDATE orders SET state='FAILED',aggregate_version=4,failure_code=$2,updated_at=now()
		WHERE id=$1 AND state='PRICED' AND aggregate_version=3`,
		attemptOrderID, domain.InventoryFailureInsufficientStock)
	if err != nil {
		return fmt.Errorf("transition order to inventory failed: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return ErrInventoryOrderConflict
	}
	eventID, err := domain.NewID()
	if err != nil {
		return fmt.Errorf("generate inventory.failed event ID: %w", err)
	}
	event, err := inventoryEvent(claim.Event, eventID, domain.EventInventoryFailed, 4,
		domain.InventoryFailedData{
			OrderID:              attemptOrderID,
			ReservationAttemptID: operationID,
			FailureCode:          domain.InventoryFailureInsufficientStock,
		})
	if err != nil {
		return err
	}
	payload, err := eventcontract.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode inventory.failed event: %w", err)
	}
	if err := insertInventoryOutboxTx(ctx, tx, event, payload); err != nil {
		return err
	}
	if err := insertInventoryNotificationTx(
		ctx,
		tx,
		event,
		notificationEmail,
		domain.NotificationTypeOrderInventoryFailedEmail,
		domain.NotificationTemplateOrderInventoryFailed,
		domain.OrderInventoryFailedNotificationData{
			OrderID:              attemptOrderID,
			ReservationAttemptID: operationID,
			FailureCode:          domain.InventoryFailureInsufficientStock,
		},
	); err != nil {
		return err
	}
	return nil
}

func inventoryEvent(source domain.EventEnvelope, eventID, eventType string, aggregateVersion int64, data any) (domain.EventEnvelope, error) {
	encodedData, err := json.Marshal(data)
	if err != nil {
		return domain.EventEnvelope{}, err
	}
	causationID := source.ID
	return domain.EventEnvelope{
		ID:            eventID,
		Type:          eventType,
		SchemaVersion: 1,
		OccurredAt:    time.Now().UTC(),
		CorrelationID: source.CorrelationID,
		CausationID:   &causationID,
		Aggregate: domain.EventAggregate{
			Type:    "order",
			ID:      source.Aggregate.ID,
			Version: aggregateVersion,
		},
		Data: encodedData,
	}, nil
}

func insertInventoryOutboxTx(ctx context.Context, tx pgx.Tx, event domain.EventEnvelope, payload []byte) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox_events
		(id,aggregate_type,aggregate_id,aggregate_version,event_type,schema_version,payload,created_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
		event.ID, event.Aggregate.Type, event.Aggregate.ID, event.Aggregate.Version,
		event.Type, event.SchemaVersion, payload, event.OccurredAt); err != nil {
		return fmt.Errorf("insert %s outbox event: %w", event.Type, err)
	}
	return nil
}

func (r *InventoryRepository) verifyTerminalIdentityTx(ctx context.Context, tx pgx.Tx, claim InboxClaim, operationID string) error {
	if err := eventcontract.Validate(claim.Event); err != nil {
		return fmt.Errorf("validate inventory terminal source event: %w", err)
	}
	if claim.Event.Type != domain.EventPricingCompleted ||
		claim.Event.Aggregate.Type != "order" ||
		claim.Event.Aggregate.Version != 3 ||
		claim.Event.ID != claim.MessageID ||
		canonicalInventoryUUID(claim.Event.ID) != operationID {
		return ErrInventoryOperationConflict
	}
	var data domain.PricingCompletedData
	if err := json.Unmarshal(claim.Event.Data, &data); err != nil ||
		data.OrderID != claim.Event.Aggregate.ID ||
		data.Currency != "INR" || data.PricingResultID == "" || data.TotalPaise <= 0 {
		return ErrInventoryPricingConflict
	}
	data.PricingResultID = canonicalInventoryUUID(data.PricingResultID)
	data.OrderID = canonicalInventoryUUID(data.OrderID)

	var attemptOrderID, persistedPricingResultID, persistedCurrency string
	var persistedTotal int64
	var persistedRequestHash, persistedIdentityHash []byte
	err := tx.QueryRow(ctx, `
		SELECT order_id::text,request_hash,COALESCE(pricing_result_id::text,''),
		       COALESCE(currency,''),COALESCE(total_paise,0),identity_hash
		FROM inventory_reservation_attempts WHERE id=$1 FOR UPDATE`, operationID).
		Scan(&attemptOrderID, &persistedRequestHash, &persistedPricingResultID,
			&persistedCurrency, &persistedTotal, &persistedIdentityHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrInventoryAttemptInProgress
	}
	if err != nil {
		return fmt.Errorf("lock inventory identity: %w", err)
	}
	if attemptOrderID != data.OrderID ||
		persistedPricingResultID != data.PricingResultID ||
		persistedCurrency != data.Currency ||
		persistedTotal != data.TotalPaise ||
		len(persistedIdentityHash) != 32 {
		return ErrInventoryOperationConflict
	}

	var persistedCurrencyCheck string
	var persistedTotalCheck int64
	err = tx.QueryRow(ctx, `
		SELECT currency,total_paise
		FROM pricing_results
		WHERE id=$1 AND order_id=$2`, data.PricingResultID, data.OrderID).
		Scan(&persistedCurrencyCheck, &persistedTotalCheck)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrInventoryPricingConflict
	}
	if err != nil {
		return fmt.Errorf("load terminal pricing result: %w", err)
	}
	if persistedCurrencyCheck != data.Currency || persistedTotalCheck != data.TotalPaise {
		return ErrInventoryPricingConflict
	}

	rows, err := tx.Query(ctx, `
		SELECT line_number,sku,quantity
		FROM order_items
		WHERE order_id=$1
		ORDER BY line_number`, data.OrderID)
	if err != nil {
		return fmt.Errorf("load terminal order items: %w", err)
	}
	items := make([]domain.InventoryReservationItem, 0)
	for rows.Next() {
		var item domain.InventoryReservationItem
		if err := rows.Scan(&item.LineNumber, &item.SKU, &item.Quantity); err != nil {
			rows.Close()
			return fmt.Errorf("scan terminal order item: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("read terminal order items: %w", err)
	}
	rows.Close()

	wantRequestHash, err := inventoryRequestHash(data.OrderID, items)
	if err != nil {
		return err
	}
	if !equalBytes(persistedRequestHash, wantRequestHash) {
		return ErrInventoryOperationConflict
	}
	wantIdentityHash, err := inventoryIdentityHash(operationID, data.OrderID, data.PricingResultID,
		data.Currency, data.TotalPaise, items)
	if err != nil {
		return err
	}
	if !equalBytes(persistedIdentityHash, wantIdentityHash) {
		return ErrInventoryOperationConflict
	}
	return nil
}

type inventoryReservationIdentity struct {
	PricingResultID string
	Currency        string
	TotalPaise      int64
}

func (r *InventoryRepository) Reserve(ctx context.Context, operationID, orderID string, items []domain.InventoryReservationItem) (domain.InventoryReservationResult, error) {
	return r.reserve(ctx, operationID, orderID, "", inventoryReservationIdentity{}, items)
}

func (r *InventoryRepository) ReservePricingCompleted(ctx context.Context, operationID, orderID, pricingResultID, currency string, totalPaise int64, items []domain.InventoryReservationItem) (domain.InventoryReservationResult, error) {
	pricingResultID = canonicalInventoryUUID(pricingResultID)
	if !validInventoryUUID(pricingResultID) || currency != "INR" || totalPaise <= 0 {
		return domain.InventoryReservationResult{}, ErrInventoryPricingConflict
	}
	return r.reserve(ctx, operationID, orderID, pricingResultID,
		inventoryReservationIdentity{
			PricingResultID: pricingResultID,
			Currency:        currency,
			TotalPaise:      totalPaise,
		}, items)
}

func (r *InventoryRepository) reserve(ctx context.Context, operationID, orderID, pricingResultID string, identity inventoryReservationIdentity, items []domain.InventoryReservationItem) (domain.InventoryReservationResult, error) {
	if !validInventoryUUID(operationID) || !validInventoryUUID(orderID) {
		return domain.InventoryReservationResult{}, ErrInvalidInventoryReservation
	}
	operationID = canonicalInventoryUUID(operationID)
	orderID = canonicalInventoryUUID(orderID)
	if err := validateInventoryItems(items); err != nil {
		return domain.InventoryReservationResult{}, err
	}
	items = append([]domain.InventoryReservationItem(nil), items...)
	sort.Slice(items, func(i, j int) bool {
		return items[i].LineNumber < items[j].LineNumber
	})
	requestHash, err := inventoryRequestHash(orderID, items)
	if err != nil {
		return domain.InventoryReservationResult{}, err
	}
	var identityHash []byte
	if identity.PricingResultID != "" {
		identityHash, err = inventoryIdentityHash(operationID, orderID, identity.PricingResultID, identity.Currency, identity.TotalPaise, items)
		if err != nil {
			return domain.InventoryReservationResult{}, err
		}
	}

	ctx, cancel := boundedContext(ctx, r.queryTimeout)
	defer cancel()
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.InventoryReservationResult{}, fmt.Errorf("begin inventory reservation transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	var orderState string
	var orderVersion int64
	err = tx.QueryRow(ctx, `SELECT state,aggregate_version FROM orders WHERE id=$1 FOR UPDATE`, orderID).
		Scan(&orderState, &orderVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.InventoryReservationResult{}, ErrNotFound
	}
	if err != nil {
		return domain.InventoryReservationResult{}, fmt.Errorf("lock order for inventory reservation: %w", err)
	}

	existing, err := loadInventoryAttempt(ctx, tx, operationID)
	if err == nil {
		if existing.OrderID != orderID || !bytes.Equal(existing.RequestHash, requestHash) {
			return domain.InventoryReservationResult{}, ErrInventoryOperationConflict
		}
		if identity.PricingResultID != "" {
			if existing.PricingResultID != identity.PricingResultID ||
				existing.Currency != identity.Currency ||
				existing.TotalPaise != identity.TotalPaise ||
				len(existing.IdentityHash) != 32 ||
				!bytes.Equal(existing.IdentityHash, identityHash) {
				return domain.InventoryReservationResult{}, ErrInventoryOperationConflict
			}
		}
		if existing.Outcome == "PENDING" {
			return domain.InventoryReservationResult{}, ErrInventoryAttemptInProgress
		}
		return existing.Result, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return domain.InventoryReservationResult{}, fmt.Errorf("load inventory reservation attempt: %w", err)
	}

	if orderState != "PRICED" || orderVersion != 3 {
		return domain.InventoryReservationResult{}, ErrInventoryOrderConflict
	}
	if err := verifyInventoryOrderItems(ctx, tx, orderID, items); err != nil {
		return domain.InventoryReservationResult{}, err
	}

	var pricingResultIDValue any
	var currencyValue any
	var totalPaiseValue any
	var identityHashValue any
	if identity.PricingResultID != "" {
		pricingResultIDValue = identity.PricingResultID
		currencyValue = identity.Currency
		totalPaiseValue = identity.TotalPaise
		identityHashValue = identityHash
	}

	insertTag, err := tx.Exec(ctx, `
		INSERT INTO inventory_reservation_attempts
		(id,order_id,request_hash,outcome,pricing_result_id,currency,total_paise,identity_hash)
		VALUES($1,$2,$3,'PENDING',$4,$5,$6,$7)
		ON CONFLICT(id) DO NOTHING`,
		operationID, orderID, requestHash,
		pricingResultIDValue, currencyValue, totalPaiseValue, identityHashValue)
	if err != nil {
		return domain.InventoryReservationResult{}, fmt.Errorf("insert inventory reservation attempt: %w", err)
	}
	if insertTag.RowsAffected() == 0 {
		existing, err := loadInventoryAttempt(ctx, tx, operationID)
		if err != nil {
			return domain.InventoryReservationResult{}, fmt.Errorf("load conflicting inventory reservation attempt: %w", err)
		}
		if existing.OrderID != orderID || !bytes.Equal(existing.RequestHash, requestHash) {
			return domain.InventoryReservationResult{}, ErrInventoryOperationConflict
		}
		if identity.PricingResultID != "" {
			if existing.PricingResultID != identity.PricingResultID ||
				existing.Currency != identity.Currency ||
				existing.TotalPaise != identity.TotalPaise ||
				len(existing.IdentityHash) != 32 ||
				!bytes.Equal(existing.IdentityHash, identityHash) {
				return domain.InventoryReservationResult{}, ErrInventoryOperationConflict
			}
		}
		if existing.Outcome == "PENDING" {
			return domain.InventoryReservationResult{}, ErrInventoryAttemptInProgress
		}
		return existing.Result, nil
	}

	quantities, err := aggregateInventoryQuantities(items)
	if err != nil {
		return domain.InventoryReservationResult{}, err
	}
	skus := make([]string, 0, len(quantities))
	for sku := range quantities {
		skus = append(skus, sku)
	}
	sort.Strings(skus)

	stocks := make(map[string]inventoryStockSnapshot, len(skus))
	insufficient := false
	for _, sku := range skus {
		var available, reserved int64
		err := tx.QueryRow(ctx, `
			SELECT available_quantity,reserved_quantity
			FROM inventory_stock WHERE sku=$1 FOR UPDATE`, sku).
			Scan(&available, &reserved)
		if errors.Is(err, pgx.ErrNoRows) {
			stocks[sku] = inventoryStockSnapshot{}
			insufficient = true
			continue
		}
		if err != nil {
			return domain.InventoryReservationResult{}, fmt.Errorf("lock inventory stock %q: %w", sku, err)
		}
		if reserved > math.MaxInt64-quantities[sku] {
			return domain.InventoryReservationResult{}, ErrInventoryStockConflict
		}
		stocks[sku] = inventoryStockSnapshot{available: available, reserved: reserved, found: true}
		if quantities[sku] > available {
			insufficient = true
		}
	}

	now := time.Now().UTC()
	if insufficient {
		tag, err := tx.Exec(ctx, `
			UPDATE inventory_reservation_attempts
			SET outcome='INSUFFICIENT_STOCK',failure_code='insufficient_stock',completed_at=$2
			WHERE id=$1 AND outcome='PENDING'`,
			operationID, now)
		if err != nil {
			return domain.InventoryReservationResult{}, fmt.Errorf("persist insufficient inventory outcome: %w", err)
		}
		if tag.RowsAffected() != 1 {
			return domain.InventoryReservationResult{}, ErrInventoryOperationConflict
		}
		for _, item := range items {
			stock := stocks[item.SKU]
			if _, err := tx.Exec(ctx, `
				INSERT INTO inventory_reservation_lines
				(attempt_id,order_id,line_number,sku,quantity_requested,outcome,available_before,available_after,reserved_before,reserved_after)
				VALUES($1,$2,$3,$4,$5,'INSUFFICIENT_STOCK',$6,$6,$7,$7)`,
				operationID, orderID, item.LineNumber, item.SKU, item.Quantity,
				stock.available, stock.reserved); err != nil {
				return domain.InventoryReservationResult{}, fmt.Errorf("persist insufficient inventory line: %w", err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			return domain.InventoryReservationResult{}, fmt.Errorf("commit insufficient inventory outcome: %w", err)
		}
		return domain.InventoryReservationResult{
			OperationID: operationID, OrderID: orderID,
			Outcome:     domain.InventoryOutcomeInsufficientStock,
			FailureCode: domain.InventoryFailureInsufficientStock,
		}, nil
	}

	for _, sku := range skus {
		quantity := quantities[sku]
		stock := stocks[sku]
		tag, err := tx.Exec(ctx, `
			UPDATE inventory_stock
			SET available_quantity=available_quantity-$2,
			    reserved_quantity=reserved_quantity+$2,
			    updated_at=now()
			WHERE sku=$1 AND available_quantity>= $2
			  AND reserved_quantity<= $3`,
			sku, quantity, math.MaxInt64-quantity)
		if err != nil {
			return domain.InventoryReservationResult{}, fmt.Errorf("reserve inventory stock %q: %w", sku, err)
		}
		if tag.RowsAffected() != 1 {
			return domain.InventoryReservationResult{}, ErrInventoryStockConflict
		}
		stocks[sku] = inventoryStockSnapshot{
			available: stock.available - quantity,
			reserved:  stock.reserved + quantity,
			found:     true,
		}
	}
	sequential := make(map[string]inventoryStockSnapshot, len(stocks))
	for _, sku := range skus {
		sequential[sku] = inventoryStockSnapshot{
			available: stocks[sku].available + quantities[sku],
			reserved:  stocks[sku].reserved - quantities[sku],
			found:     true,
		}
	}
	for _, item := range items {
		cursor := sequential[item.SKU]
		if cursor.available < item.Quantity || cursor.reserved > math.MaxInt64-item.Quantity {
			return domain.InventoryReservationResult{}, ErrInventoryStockConflict
		}
		availableBefore := cursor.available
		reservedBefore := cursor.reserved
		availableAfter := availableBefore - item.Quantity
		reservedAfter := reservedBefore + item.Quantity
		if _, err := tx.Exec(ctx, `
			INSERT INTO inventory_reservation_lines
			(attempt_id,order_id,line_number,sku,quantity_requested,outcome,available_before,available_after,reserved_before,reserved_after)
			VALUES($1,$2,$3,$4,$5,'RESERVED',$6,$7,$8,$9)`,
			operationID, orderID, item.LineNumber, item.SKU, item.Quantity,
			availableBefore,
			availableAfter,
			reservedBefore,
			reservedAfter); err != nil {
			return domain.InventoryReservationResult{}, fmt.Errorf("persist reserved inventory line: %w", err)
		}
		sequential[item.SKU] = inventoryStockSnapshot{
			available: availableAfter,
			reserved:  reservedAfter,
			found:     true,
		}
	}
	tag, err := tx.Exec(ctx, `
		UPDATE inventory_reservation_attempts
		SET outcome='SUCCEEDED',completed_at=$2
		WHERE id=$1 AND outcome='PENDING'`,
		operationID, now)
	if err != nil {
		return domain.InventoryReservationResult{}, fmt.Errorf("persist successful inventory outcome: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return domain.InventoryReservationResult{}, ErrInventoryOperationConflict
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.InventoryReservationResult{}, fmt.Errorf("commit inventory reservation: %w", err)
	}
	return domain.InventoryReservationResult{
		OperationID: operationID,
		OrderID:     orderID,
		Outcome:     domain.InventoryOutcomeSucceeded,
	}, nil
}

type inventoryAttempt struct {
	OrderID         string
	RequestHash     []byte
	PricingResultID string
	Currency        string
	TotalPaise      int64
	IdentityHash    []byte
	Outcome         string
	FailureCode     string
	Result          domain.InventoryReservationResult
}

func loadInventoryAttempt(ctx context.Context, tx pgx.Tx, operationID string) (inventoryAttempt, error) {
	var attempt inventoryAttempt
	var failureCode string
	var pricingResultID pgtype.Text
	var currency pgtype.Text
	var totalPaise pgtype.Int8
	var identityHash []byte
	err := tx.QueryRow(ctx, `
		SELECT order_id::text,request_hash,pricing_result_id::text,
		       COALESCE(currency,''),COALESCE(total_paise,0),
		       identity_hash,outcome,COALESCE(failure_code,'')
		FROM inventory_reservation_attempts WHERE id=$1`, operationID).
		Scan(&attempt.OrderID, &attempt.RequestHash, &pricingResultID, &currency,
			&totalPaise, &identityHash, &attempt.Outcome, &failureCode)
	if err != nil {
		return inventoryAttempt{}, err
	}
	if pricingResultID.Valid {
		attempt.PricingResultID = pricingResultID.String
	}
	if currency.Valid {
		attempt.Currency = currency.String
	}
	if totalPaise.Valid {
		attempt.TotalPaise = totalPaise.Int64
	}
	attempt.IdentityHash = identityHash
	attempt.FailureCode = failureCode
	attempt.Result = domain.InventoryReservationResult{
		OperationID: operationID,
		OrderID:     attempt.OrderID,
		Outcome:     attempt.Outcome,
		FailureCode: attempt.FailureCode,
	}
	if attempt.Outcome == "INSUFFICIENT_STOCK" {
		attempt.Result.Outcome = domain.InventoryOutcomeInsufficientStock
		attempt.Result.FailureCode = domain.InventoryFailureInsufficientStock
	}
	if attempt.Outcome == "SUCCEEDED" {
		attempt.Result.Outcome = domain.InventoryOutcomeSucceeded
		attempt.Result.FailureCode = ""
	}
	return attempt, nil
}

func validateInventoryItems(items []domain.InventoryReservationItem) error {
	if len(items) == 0 || len(items) > 100 {
		return ErrInvalidInventoryReservation
	}
	seen := make(map[int64]struct{}, len(items))
	for _, item := range items {
		if item.LineNumber <= 0 || item.Quantity <= 0 ||
			strings.TrimSpace(item.SKU) == "" || len(item.SKU) > 100 ||
			strings.TrimSpace(item.SKU) != item.SKU {
			return ErrInvalidInventoryReservation
		}
		if _, exists := seen[item.LineNumber]; exists {
			return ErrInvalidInventoryReservation
		}
		seen[item.LineNumber] = struct{}{}
	}
	return nil
}

func inventoryRequestHash(orderID string, items []domain.InventoryReservationItem) ([]byte, error) {
	canonical := append([]domain.InventoryReservationItem(nil), items...)
	sort.Slice(canonical, func(i, j int) bool {
		return canonical[i].LineNumber < canonical[j].LineNumber
	})
	encoded, err := json.Marshal(struct {
		OrderID string                            `json:"order_id"`
		Items   []domain.InventoryReservationItem `json:"items"`
	}{OrderID: orderID, Items: canonical})
	if err != nil {
		return nil, fmt.Errorf("encode inventory reservation request: %w", err)
	}
	digest := sha256.Sum256(encoded)
	return digest[:], nil
}

func inventoryIdentityHash(operationID, orderID, pricingResultID, currency string, totalPaise int64, items []domain.InventoryReservationItem) ([]byte, error) {
	canonical := append([]domain.InventoryReservationItem(nil), items...)
	sort.Slice(canonical, func(i, j int) bool {
		return canonical[i].LineNumber < canonical[j].LineNumber
	})
	encoded, err := json.Marshal(struct {
		Version         int                               `json:"version"`
		OperationID     string                            `json:"operation_id"`
		OrderID         string                            `json:"order_id"`
		PricingResultID string                            `json:"pricing_result_id"`
		Currency        string                            `json:"currency"`
		TotalPaise      int64                             `json:"total_paise"`
		Items           []domain.InventoryReservationItem `json:"items"`
	}{
		Version:         1,
		OperationID:     canonicalInventoryUUID(operationID),
		OrderID:         canonicalInventoryUUID(orderID),
		PricingResultID: canonicalInventoryUUID(pricingResultID),
		Currency:        currency,
		TotalPaise:      totalPaise,
		Items:           canonical,
	})
	if err != nil {
		return nil, fmt.Errorf("encode inventory reservation identity: %w", err)
	}
	digest := sha256.Sum256(encoded)
	return digest[:], nil
}

func verifyInventoryOrderItems(ctx context.Context, tx pgx.Tx, orderID string, items []domain.InventoryReservationItem) error {
	rows, err := tx.Query(ctx, `
		SELECT line_number,sku,quantity
		FROM order_items WHERE order_id=$1
		ORDER BY line_number FOR UPDATE`, orderID)
	if err != nil {
		return fmt.Errorf("lock persisted order items: %w", err)
	}
	defer rows.Close()
	index := 0
	for rows.Next() {
		var lineNumber int64
		var sku string
		var quantity int64
		if err := rows.Scan(&lineNumber, &sku, &quantity); err != nil {
			return fmt.Errorf("scan persisted order item: %w", err)
		}
		if index >= len(items) ||
			items[index].LineNumber != lineNumber ||
			items[index].SKU != sku ||
			items[index].Quantity != quantity {
			return ErrInventoryItemConflict
		}
		index++
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read persisted order items: %w", err)
	}
	if index != len(items) {
		return ErrInventoryItemConflict
	}
	return nil
}

func aggregateInventoryQuantities(items []domain.InventoryReservationItem) (map[string]int64, error) {
	quantities := make(map[string]int64)
	for _, item := range items {
		if current, exists := quantities[item.SKU]; exists && current > math.MaxInt64-item.Quantity {
			return nil, ErrInvalidInventoryReservation
		}
		quantities[item.SKU] += item.Quantity
	}
	return quantities, nil
}

func validInventoryUUID(value string) bool {
	if len(value) != 36 ||
		value[8] != '-' || value[13] != '-' || value[18] != '-' || value[23] != '-' {
		return false
	}
	for index, char := range value {
		if index == 8 || index == 13 || index == 18 || index == 23 {
			continue
		}
		if !((char >= '0' && char <= '9') || (char >= 'a' && char <= 'f') || (char >= 'A' && char <= 'F')) {
			return false
		}
	}
	return true
}

func canonicalInventoryUUID(value string) string {
	return strings.ToLower(value)
}
