-- +goose Up
CREATE TABLE inventory_stock (
    sku VARCHAR(100) PRIMARY KEY CHECK (length(btrim(sku)) BETWEEN 1 AND 100 AND btrim(sku) = sku),
    available_quantity BIGINT NOT NULL CHECK (available_quantity >= 0),
    reserved_quantity BIGINT NOT NULL CHECK (reserved_quantity >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE inventory_reservation_attempts (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES orders(id) ON DELETE RESTRICT,
    request_hash BYTEA NOT NULL CHECK (octet_length(request_hash) = 32),
    outcome VARCHAR(20) NOT NULL CHECK (outcome IN ('PENDING', 'SUCCEEDED', 'INSUFFICIENT_STOCK')),
    failure_code VARCHAR(100),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    UNIQUE (order_id, id),
    CHECK (
        (outcome = 'PENDING' AND failure_code IS NULL AND completed_at IS NULL)
        OR (outcome = 'SUCCEEDED' AND failure_code IS NULL AND completed_at IS NOT NULL)
        OR (outcome = 'INSUFFICIENT_STOCK' AND failure_code = 'insufficient_stock' AND completed_at IS NOT NULL)
    )
);

CREATE TABLE inventory_reservation_lines (
    attempt_id UUID NOT NULL,
    order_id UUID NOT NULL,
    line_number INTEGER NOT NULL CHECK (line_number >= 1),
    sku VARCHAR(100) NOT NULL CHECK (length(btrim(sku)) BETWEEN 1 AND 100),
    quantity_requested BIGINT NOT NULL CHECK (quantity_requested > 0),
    outcome VARCHAR(20) NOT NULL CHECK (outcome IN ('RESERVED', 'INSUFFICIENT_STOCK')),
    available_before BIGINT NOT NULL CHECK (available_before >= 0),
    available_after BIGINT NOT NULL CHECK (available_after >= 0),
    reserved_before BIGINT NOT NULL CHECK (reserved_before >= 0),
    reserved_after BIGINT NOT NULL CHECK (reserved_after >= 0),
    PRIMARY KEY (attempt_id, line_number),
    FOREIGN KEY (attempt_id, order_id) REFERENCES inventory_reservation_attempts(id, order_id) ON DELETE RESTRICT,
    FOREIGN KEY (order_id, line_number) REFERENCES order_items(order_id, line_number) ON DELETE RESTRICT
);

CREATE INDEX inventory_reservation_attempts_order_idx
    ON inventory_reservation_attempts(order_id, created_at DESC);
CREATE INDEX inventory_reservation_lines_order_idx
    ON inventory_reservation_lines(order_id, line_number);

-- +goose Down
DO $$
BEGIN
    RAISE EXCEPTION '000009_inventory_reservations.sql is forward-only; use a reviewed forward migration for any future schema change';
END
$$;
