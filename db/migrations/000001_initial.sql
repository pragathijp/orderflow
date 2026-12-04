-- +goose Up
CREATE TABLE orders (
    id UUID PRIMARY KEY,
    customer_reference VARCHAR(128),
    state VARCHAR(32) NOT NULL CHECK (state IN (
        'PENDING', 'PRICING', 'PRICED', 'INVENTORY_RESERVED', 'CONFIRMED', 'FAILED'
    )),
    currency CHAR(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    aggregate_version BIGINT NOT NULL CHECK (aggregate_version >= 1),
    failure_code VARCHAR(100),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX orders_created_at_id_idx ON orders (created_at, id);
CREATE INDEX orders_state_updated_at_idx ON orders (state, updated_at);

CREATE TABLE order_items (
    order_id UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    line_number INTEGER NOT NULL CHECK (line_number >= 1),
    sku VARCHAR(100) NOT NULL CHECK (length(sku) >= 1),
    quantity BIGINT NOT NULL CHECK (quantity > 0),
    PRIMARY KEY (order_id, line_number)
);

CREATE INDEX order_items_sku_idx ON order_items (sku);

CREATE TABLE api_idempotency (
    scope VARCHAR(64) NOT NULL,
    idempotency_key VARCHAR(200) NOT NULL,
    request_hash BYTEA NOT NULL CHECK (octet_length(request_hash) = 32),
    order_id UUID NOT NULL REFERENCES orders(id),
    response_status SMALLINT,
    response_body JSONB,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope, idempotency_key),
    CHECK (
        (response_status IS NULL AND response_body IS NULL)
        OR (response_status = 202 AND response_body IS NOT NULL)
    )
);

CREATE TABLE outbox_events (
    id UUID PRIMARY KEY,
    aggregate_type VARCHAR(50) NOT NULL,
    aggregate_id UUID NOT NULL,
    aggregate_version BIGINT NOT NULL CHECK (aggregate_version >= 1),
    event_type VARCHAR(100) NOT NULL,
    schema_version INTEGER NOT NULL CHECK (schema_version >= 1),
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ,
    publish_attempts INTEGER NOT NULL DEFAULT 0 CHECK (publish_attempts >= 0),
    last_error TEXT,
    UNIQUE (aggregate_id, aggregate_version, event_type)
);

CREATE INDEX outbox_events_unpublished_idx
    ON outbox_events (created_at, id)
    WHERE published_at IS NULL;

-- +goose Down
DROP TABLE IF EXISTS outbox_events;
DROP TABLE IF EXISTS api_idempotency;
DROP TABLE IF EXISTS order_items;
DROP TABLE IF EXISTS orders;
