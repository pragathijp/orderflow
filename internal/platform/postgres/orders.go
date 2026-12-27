package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/eventcontract"
)

var (
	ErrIdempotencyConflict = errors.New("idempotency key was already used with a different request")
	ErrNotFound            = errors.New("order not found")
)

const idempotencyScope = "local"

type Store struct {
	pool         *pgxpool.Pool
	queryTimeout time.Duration
}

func NewStore(pool *pgxpool.Pool, queryTimeout time.Duration) *Store {
	return &Store{pool: pool, queryTimeout: queryTimeout}
}

func RequestHash(request domain.CreateOrder) ([]byte, error) {
	canonical, err := json.Marshal(request)
	if err != nil {
		return nil, fmt.Errorf("encode canonical order request: %w", err)
	}
	hash := sha256.Sum256(canonical)
	return hash[:], nil
}

func (s *Store) AcceptOrder(ctx context.Context, key string, request domain.CreateOrder, requestHash []byte) (domain.AcceptedOrder, error) {
	ctx, cancel := context.WithTimeout(ctx, s.queryTimeout)
	defer cancel()

	orderID, err := domain.NewID()
	if err != nil {
		return domain.AcceptedOrder{}, err
	}
	correlationID, err := domain.NewID()
	if err != nil {
		return domain.AcceptedOrder{}, err
	}
	eventID, err := domain.NewID()
	if err != nil {
		return domain.AcceptedOrder{}, err
	}
	now := time.Now().UTC()
	accepted := domain.AcceptedOrder{OrderID: orderID, State: domain.OrderStatePending, CorrelationID: correlationID}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.AcceptedOrder{}, fmt.Errorf("begin order transaction: %w", err)
	}
	defer func() {
		rollbackCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()

	_, err = tx.Exec(ctx, `
		INSERT INTO orders (id, customer_reference, notification_email, state, currency, aggregate_version, created_at, updated_at)
		VALUES ($1, NULLIF($2, ''), NULLIF($3, ''), 'PENDING', $4, 1, $5, $5)`,
		orderID, request.CustomerReference, request.NotificationEmail, request.Currency, now)
	if err != nil {
		return domain.AcceptedOrder{}, fmt.Errorf("insert order: %w", err)
	}

	skus := make([]string, len(request.Items))
	quantities := make([]int64, len(request.Items))
	for i, item := range request.Items {
		skus[i] = item.SKU
		quantities[i] = item.Quantity
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO order_items (order_id, line_number, sku, quantity)
		SELECT $1, ordinality::integer, sku, quantity
		FROM unnest($2::text[], $3::bigint[]) WITH ORDINALITY AS lines(sku, quantity, ordinality)`,
		orderID, skus, quantities)
	if err != nil {
		return domain.AcceptedOrder{}, fmt.Errorf("insert order items: %w", err)
	}

	result, err := tx.Exec(ctx, `
		INSERT INTO api_idempotency (scope, idempotency_key, request_hash, order_id, created_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (scope, idempotency_key) DO NOTHING`,
		idempotencyScope, key, requestHash, orderID, now)
	if err != nil {
		return domain.AcceptedOrder{}, fmt.Errorf("insert idempotency record: %w", err)
	}
	if result.RowsAffected() == 0 {
		if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			return domain.AcceptedOrder{}, fmt.Errorf("rollback duplicate order attempt: %w", err)
		}
		return s.existingIdempotency(ctx, key, requestHash)
	}

	data, err := json.Marshal(domain.OrderCreatedData{
		OrderID: orderID, Currency: request.Currency, Items: request.Items,
	})
	if err != nil {
		return domain.AcceptedOrder{}, fmt.Errorf("encode order.created data: %w", err)
	}
	envelope := domain.EventEnvelope{
		ID:            eventID,
		Type:          "order.created",
		SchemaVersion: 1,
		OccurredAt:    now,
		CorrelationID: correlationID,
		CausationID:   nil,
		Aggregate: domain.EventAggregate{
			Type:    "order",
			ID:      orderID,
			Version: 1,
		},
		Data: data,
	}
	payload, err := eventcontract.Marshal(envelope)
	if err != nil {
		return domain.AcceptedOrder{}, fmt.Errorf("encode order.created event: %w", err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO outbox_events (id, aggregate_type, aggregate_id, aggregate_version, event_type, schema_version, payload, created_at)
		VALUES ($1, 'order', $2, 1, 'order.created', 1, $3, $4)`,
		eventID, orderID, payload, now)
	if err != nil {
		return domain.AcceptedOrder{}, fmt.Errorf("insert order.created outbox event: %w", err)
	}

	response, err := json.Marshal(accepted)
	if err != nil {
		return domain.AcceptedOrder{}, fmt.Errorf("encode accepted response: %w", err)
	}
	updateTag, err := tx.Exec(ctx, `
		UPDATE api_idempotency
		SET response_status = 202, response_body = $3
		WHERE scope = $1 AND idempotency_key = $2`,
		idempotencyScope, key, response)
	if err != nil {
		return domain.AcceptedOrder{}, fmt.Errorf("store idempotent response: %w", err)
	}
	if updateTag.RowsAffected() != 1 {
		return domain.AcceptedOrder{}, errors.New("idempotency result row was not updated")
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.AcceptedOrder{}, fmt.Errorf("commit order transaction: %w", err)
	}
	return accepted, nil
}

func (s *Store) existingIdempotency(ctx context.Context, key string, requestHash []byte) (domain.AcceptedOrder, error) {
	var storedHash []byte
	var responseStatus int16
	var responseBody []byte
	err := s.pool.QueryRow(ctx, `
		SELECT request_hash, response_status, response_body
		FROM api_idempotency
		WHERE scope = $1 AND idempotency_key = $2`, idempotencyScope, key).Scan(&storedHash, &responseStatus, &responseBody)
	if err != nil {
		return domain.AcceptedOrder{}, fmt.Errorf("read existing idempotency result: %w", err)
	}
	if !bytes.Equal(storedHash, requestHash) {
		return domain.AcceptedOrder{}, ErrIdempotencyConflict
	}
	var accepted domain.AcceptedOrder
	if responseStatus != 202 || len(responseBody) == 0 {
		return domain.AcceptedOrder{}, errors.New("stored idempotency result is incomplete")
	}
	if err := json.Unmarshal(responseBody, &accepted); err != nil {
		return domain.AcceptedOrder{}, fmt.Errorf("decode stored idempotency result: %w", err)
	}
	return accepted, nil
}

func (s *Store) GetOrder(ctx context.Context, id string) (domain.Order, error) {
	ctx, cancel := context.WithTimeout(ctx, s.queryTimeout)
	defer cancel()

	rows, err := s.pool.Query(ctx, `
		SELECT o.id, o.state, o.currency, o.created_at, o.updated_at, o.aggregate_version,
		       o.failure_code, i.sku, i.quantity
		FROM orders AS o
	JOIN order_items AS i ON i.order_id = o.id
		WHERE o.id = $1
		ORDER BY i.line_number`, id)
	if err != nil {
		return domain.Order{}, fmt.Errorf("query order: %w", err)
	}
	defer rows.Close()

	var order domain.Order
	found := false
	for rows.Next() {
		var state string
		var failureCode pgtype.Text
		var item domain.OrderItem
		if err := rows.Scan(&order.ID, &state, &order.Currency, &order.CreatedAt, &order.UpdatedAt,
			&order.AggregateVersion, &failureCode, &item.SKU, &item.Quantity); err != nil {
			return domain.Order{}, fmt.Errorf("scan order: %w", err)
		}
		if !found {
			order.State = domain.OrderState(state)
			if failureCode.Valid {
				order.FailureCode = failureCode.String
			}
			found = true
		}
		order.Items = append(order.Items, item)
	}
	if err := rows.Err(); err != nil {
		return domain.Order{}, fmt.Errorf("read order rows: %w", err)
	}
	if !found {
		return domain.Order{}, ErrNotFound
	}
	order.CreatedAt = order.CreatedAt.UTC()
	order.UpdatedAt = order.UpdatedAt.UTC()
	if order.State == domain.OrderState("PRICED") && order.AggregateVersion == 3 {
		pricing, err := s.getPricingResult(ctx, id)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return order, nil
			}
			return domain.Order{}, err
		}
		order.Pricing = pricing
	}
	return order, nil
}

func (s *Store) getPricingResult(ctx context.Context, orderID string) (*domain.PricingResult, error) {
	var pricing domain.PricingResult
	err := s.pool.QueryRow(ctx, `
		SELECT pr.id::text, pr.quote_id, pr.currency, pr.catalog_version, pr.total_paise
		FROM pricing_results AS pr
		JOIN pricing_attempts AS pa
		  ON pa.id = pr.pricing_attempt_id
		 AND pa.order_id = pr.order_id
		WHERE pr.order_id = $1
		  AND pa.status = 'SUCCEEDED'
		ORDER BY pr.created_at DESC, pr.id DESC
		LIMIT 1`, orderID).Scan(
		&pricing.ResultID,
		&pricing.QuoteID,
		&pricing.Currency,
		&pricing.CatalogVersion,
		&pricing.TotalPaise,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("query pricing result: %w", err)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT sku, quantity, unit_price_paise, line_total_paise
		FROM pricing_result_lines
		WHERE pricing_result_id = $1
		  AND order_id = $2
		ORDER BY line_number`, pricing.ResultID, orderID)
	if err != nil {
		return nil, fmt.Errorf("query pricing result lines: %w", err)
	}
	defer rows.Close()

	pricing.Lines = make([]domain.PricingLine, 0)
	for rows.Next() {
		var line domain.PricingLine
		if err := rows.Scan(&line.SKU, &line.Quantity, &line.UnitPricePaise, &line.LineTotalPaise); err != nil {
			return nil, fmt.Errorf("scan pricing result line: %w", err)
		}
		pricing.Lines = append(pricing.Lines, line)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read pricing result lines: %w", err)
	}
	var orderLineCount, resultLineCount, matchedLineCount int
	if err := s.pool.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM order_items WHERE order_id=$1),
			(SELECT count(*) FROM pricing_result_lines WHERE pricing_result_id=$2 AND order_id=$1),
			(SELECT count(*) FROM pricing_result_lines AS prl
			 JOIN order_items AS oi
			   ON oi.order_id=prl.order_id
			  AND oi.line_number=prl.line_number
			  AND oi.sku=prl.sku
			  AND oi.quantity=prl.quantity
			 WHERE prl.pricing_result_id=$2 AND prl.order_id=$1)`,
		orderID, pricing.ResultID).Scan(&orderLineCount, &resultLineCount, &matchedLineCount); err != nil {
		return nil, fmt.Errorf("query pricing result completeness: %w", err)
	}
	if orderLineCount == 0 || resultLineCount != orderLineCount || matchedLineCount != orderLineCount || len(pricing.Lines) != orderLineCount {
		return nil, ErrNotFound
	}
	var lineTotal int64
	for _, line := range pricing.Lines {
		if line.LineTotalPaise <= 0 || lineTotal > math.MaxInt64-line.LineTotalPaise {
			return nil, ErrNotFound
		}
		lineTotal += line.LineTotalPaise
	}
	if lineTotal != pricing.TotalPaise {
		return nil, ErrNotFound
	}
	return &pricing, nil
}
