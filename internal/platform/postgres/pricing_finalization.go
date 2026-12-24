package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pragathijp/orderflow/internal/domain"
	"github.com/pragathijp/orderflow/internal/eventcontract"
	"github.com/pragathijp/orderflow/internal/pricingcontract"
)

// FinalizeSuccessTx persists a RESPONSE_READY quote and its pricing.completed
// event in the caller's inbox completion transaction. Call it from the
// callback passed to Inbox.Complete; it does not begin or commit a transaction.
func (p *PricingAttempts) FinalizeSuccessTx(ctx context.Context, tx pgx.Tx, claim InboxClaim, attemptID string) error {
	orderCurrency, attempt, _, err := p.lockPricingFinalizationTx(ctx, tx, claim, attemptID, "RESPONSE_READY")
	if err != nil {
		return err
	}
	if attempt.DispatchInFlight || attempt.DispatchClaimToken != "" || len(attempt.ResponsePayload) == 0 || attempt.TerminalFailureCode != "" {
		return ErrPricingOutcomeConflict
	}

	response, err := decodeStagedQuote(attempt.ResponsePayload)
	if err != nil || validateStagedResponse(claim, attempt, response) != nil || response.CatalogVersion != attempt.CatalogVersion || response.Currency != orderCurrency {
		return ErrPricingOutcomeConflict
	}

	resultID, err := domain.NewID()
	if err != nil {
		return fmt.Errorf("generate pricing result ID: %w", err)
	}
	eventID, err := domain.NewID()
	if err != nil {
		return fmt.Errorf("generate pricing.completed event ID: %w", err)
	}
	event, err := pricingEvent(claim.Event, eventID, domain.EventPricingCompleted, domain.PricingCompletedData{
		OrderID: claim.Event.Aggregate.ID, PricingResultID: resultID,
		Currency: response.Currency, TotalPaise: response.TotalPaise,
	})
	if err != nil {
		return fmt.Errorf("encode pricing.completed data: %w", err)
	}
	payload, err := eventcontract.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode pricing.completed event: %w", err)
	}

	_, err = tx.Exec(ctx, `INSERT INTO pricing_results
		(id,order_id,pricing_attempt_id,quote_id,currency,catalog_version,total_paise)
		VALUES($1,$2,$3,$4,$5,$6,$7)`, resultID, attempt.OrderID, attempt.ID, response.QuoteID,
		response.Currency, response.CatalogVersion, response.TotalPaise)
	if err != nil {
		return fmt.Errorf("insert pricing result: %w", err)
	}
	for _, line := range response.Items {
		_, err := tx.Exec(ctx, `INSERT INTO pricing_result_lines
			(pricing_result_id,order_id,line_number,sku,quantity,unit_price_paise,line_total_paise)
			VALUES($1,$2,$3,$4,$5,$6,$7)`, resultID, attempt.OrderID, line.LineNumber, line.SKU,
			line.Quantity, line.UnitPricePaise, line.LineTotalPaise)
		if err != nil {
			return fmt.Errorf("insert pricing result line %d: %w", line.LineNumber, err)
		}
	}

	orderTag, err := tx.Exec(ctx, `UPDATE orders SET state='PRICED',aggregate_version=3,failure_code=NULL,updated_at=now()
		WHERE id=$1 AND state='PRICING' AND aggregate_version=2`, attempt.OrderID)
	if err != nil {
		return fmt.Errorf("transition order to PRICED: %w", err)
	}
	if orderTag.RowsAffected() != 1 {
		return ErrPricingOrderConflict
	}
	attemptTag, err := tx.Exec(ctx, `UPDATE pricing_attempts SET status='SUCCEEDED',last_error_code=NULL,updated_at=now()
		WHERE id=$1 AND order_id=$2 AND source_message_id=$3 AND status='RESPONSE_READY'
		AND dispatch_in_flight=false AND dispatch_claim_token IS NULL AND terminal_failure_code IS NULL`,
		attempt.ID, attempt.OrderID, attempt.SourceMessageID)
	if err != nil {
		return fmt.Errorf("mark pricing attempt succeeded: %w", err)
	}
	if attemptTag.RowsAffected() != 1 {
		return ErrPricingOutcomeConflict
	}
	if err := insertPricingOutboxTx(ctx, tx, event, payload); err != nil {
		return err
	}
	return nil
}

// FinalizeFailureTx persists a FAILURE_READY outcome and pricing.failed event
// in the caller's inbox failure transaction. Call it from the callback passed
// to Inbox.Fail; it does not begin or commit a transaction.
func (p *PricingAttempts) FinalizeFailureTx(ctx context.Context, tx pgx.Tx, claim InboxClaim, attemptID string) error {
	_, attempt, _, err := p.lockPricingFinalizationTx(ctx, tx, claim, attemptID, "FAILURE_READY")
	if err != nil {
		return err
	}
	if attempt.DispatchInFlight || attempt.DispatchClaimToken != "" || len(attempt.ResponsePayload) != 0 || !validTerminalFailureCode(attempt.TerminalFailureCode) {
		return ErrPricingOutcomeConflict
	}
	var existingResult bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pricing_results WHERE pricing_attempt_id=$1)`, attempt.ID).Scan(&existingResult); err != nil {
		return fmt.Errorf("check pricing result for failed attempt: %w", err)
	}
	if existingResult {
		return ErrPricingOutcomeConflict
	}
	eventID, err := domain.NewID()
	if err != nil {
		return fmt.Errorf("generate pricing.failed event ID: %w", err)
	}
	event, err := pricingEvent(claim.Event, eventID, domain.EventPricingFailed, domain.PricingFailedData{
		OrderID: claim.Event.Aggregate.ID, FailureCode: attempt.TerminalFailureCode,
		Retryable: false, AttemptCount: attempt.RequestAttemptCount,
	})
	if err != nil {
		return fmt.Errorf("encode pricing.failed data: %w", err)
	}
	payload, err := eventcontract.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode pricing.failed event: %w", err)
	}

	orderTag, err := tx.Exec(ctx, `UPDATE orders SET state='FAILED',aggregate_version=3,failure_code=$2,updated_at=now()
		WHERE id=$1 AND state='PRICING' AND aggregate_version=2`, attempt.OrderID, attempt.TerminalFailureCode)
	if err != nil {
		return fmt.Errorf("transition order to FAILED: %w", err)
	}
	if orderTag.RowsAffected() != 1 {
		return ErrPricingOrderConflict
	}
	attemptTag, err := tx.Exec(ctx, `UPDATE pricing_attempts SET status='FAILED',last_error_code=$2,updated_at=now()
		WHERE id=$1 AND order_id=$3 AND source_message_id=$4 AND status='FAILURE_READY'
		AND dispatch_in_flight=false AND dispatch_claim_token IS NULL AND response_payload IS NULL
		AND terminal_failure_code=$2`, attempt.ID, attempt.TerminalFailureCode, attempt.OrderID, attempt.SourceMessageID)
	if err != nil {
		return fmt.Errorf("mark pricing attempt failed: %w", err)
	}
	if attemptTag.RowsAffected() != 1 {
		return ErrPricingOutcomeConflict
	}
	if err := insertPricingOutboxTx(ctx, tx, event, payload); err != nil {
		return err
	}
	return nil
}

func (p *PricingAttempts) lockPricingFinalizationTx(ctx context.Context, tx pgx.Tx, claim InboxClaim, attemptID, requiredAttemptStatus string) (string, PricingAttempt, pricingcontract.QuoteRequest, error) {
	var emptyAttempt PricingAttempt
	var emptyRequest pricingcontract.QuoteRequest
	if err := verifyClaimTx(ctx, tx, claim); err != nil {
		return "", emptyAttempt, emptyRequest, err
	}
	if claim.Event.Type != "order.created" || claim.Event.Aggregate.Type != "order" || claim.Event.Aggregate.Version != 1 || claim.MessageID != claim.Event.ID {
		return "", emptyAttempt, emptyRequest, ErrPricingAttemptConflict
	}
	if err := eventcontract.Validate(claim.Event); err != nil {
		return "", emptyAttempt, emptyRequest, fmt.Errorf("validate pricing source event: %w", err)
	}
	var data domain.OrderCreatedData
	if err := json.Unmarshal(claim.Event.Data, &data); err != nil || data.OrderID != claim.Event.Aggregate.ID || data.Currency != "INR" {
		return "", emptyAttempt, emptyRequest, ErrPricingAttemptConflict
	}

	var state, currency string
	var version int64
	err := tx.QueryRow(ctx, `SELECT state,currency,aggregate_version FROM orders WHERE id=$1 FOR UPDATE`, data.OrderID).Scan(&state, &currency, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", emptyAttempt, emptyRequest, ErrNotFound
	}
	if err != nil {
		return "", emptyAttempt, emptyRequest, fmt.Errorf("lock order for pricing finalization: %w", err)
	}
	if state != "PRICING" || version != 2 || currency != "INR" {
		return "", emptyAttempt, emptyRequest, ErrPricingOrderConflict
	}

	attempt, err := lockPricingAttempt(ctx, tx, attemptID)
	if err != nil {
		return "", emptyAttempt, emptyRequest, err
	}
	if attempt.OrderID != data.OrderID || attempt.SourceMessageID != claim.Event.ID {
		return "", emptyAttempt, emptyRequest, ErrPricingAttemptConflict
	}
	if attempt.Status != requiredAttemptStatus {
		return "", emptyAttempt, emptyRequest, ErrPricingOutcomeConflict
	}

	rows, err := tx.Query(ctx, `SELECT line_number,sku,quantity FROM order_items WHERE order_id=$1 ORDER BY line_number`, data.OrderID)
	if err != nil {
		return "", emptyAttempt, emptyRequest, fmt.Errorf("load order lines for pricing finalization: %w", err)
	}
	index := 0
	for rows.Next() {
		var lineNumber int
		var sku string
		var quantity int64
		if err := rows.Scan(&lineNumber, &sku, &quantity); err != nil {
			rows.Close()
			return "", emptyAttempt, emptyRequest, fmt.Errorf("scan order line for pricing finalization: %w", err)
		}
		if index >= len(data.Items) || lineNumber != index+1 || sku != data.Items[index].SKU || quantity != data.Items[index].Quantity {
			rows.Close()
			return "", emptyAttempt, emptyRequest, ErrPricingAttemptConflict
		}
		index++
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return "", emptyAttempt, emptyRequest, fmt.Errorf("read order lines for pricing finalization: %w", err)
	}
	rows.Close()
	if index != len(data.Items) {
		return "", emptyAttempt, emptyRequest, ErrPricingAttemptConflict
	}

	request := quoteRequest(data, attempt.ID)
	requestHash, err := canonicalRequestHash(request)
	if err != nil {
		return "", emptyAttempt, emptyRequest, err
	}
	idempotencyKey, err := pricingcontract.IdempotencyKey(request)
	if err != nil {
		return "", emptyAttempt, emptyRequest, err
	}
	if !equalBytes(attempt.RequestHash, requestHash) || attempt.IdempotencyKey != idempotencyKey {
		return "", emptyAttempt, emptyRequest, ErrPricingAttemptConflict
	}
	return currency, attempt, request, nil
}

func decodeStagedQuote(payload []byte) (pricingcontract.QuoteResponse, error) {
	var response pricingcontract.QuoteResponse
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&response); err != nil {
		return response, err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		if err == nil {
			return response, errors.New("staged quote contains trailing JSON")
		}
		return response, err
	}
	return response, nil
}

func pricingEvent(source domain.EventEnvelope, eventID, eventType string, data any) (domain.EventEnvelope, error) {
	encodedData, err := json.Marshal(data)
	if err != nil {
		return domain.EventEnvelope{}, err
	}
	causationID := source.ID
	return domain.EventEnvelope{
		ID: eventID, Type: eventType, SchemaVersion: 1, OccurredAt: time.Now().UTC(),
		CorrelationID: source.CorrelationID, CausationID: &causationID,
		Aggregate: domain.EventAggregate{Type: "order", ID: source.Aggregate.ID, Version: 3},
		Data:      encodedData,
	}, nil
}

func insertPricingOutboxTx(ctx context.Context, tx pgx.Tx, event domain.EventEnvelope, payload []byte) error {
	_, err := tx.Exec(ctx, `INSERT INTO outbox_events
		(id,aggregate_type,aggregate_id,aggregate_version,event_type,schema_version,payload,created_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, event.ID, event.Aggregate.Type, event.Aggregate.ID,
		event.Aggregate.Version, event.Type, event.SchemaVersion, payload, event.OccurredAt)
	if err != nil {
		return fmt.Errorf("insert %s outbox event: %w", event.Type, err)
	}
	return nil
}
