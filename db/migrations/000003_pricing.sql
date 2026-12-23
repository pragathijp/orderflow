-- +goose Up
CREATE TABLE pricing_attempts (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES orders(id) ON DELETE RESTRICT,
    source_message_id UUID NOT NULL,
    request_hash BYTEA NOT NULL CHECK (octet_length(request_hash) = 32),
    idempotency_key VARCHAR(128) NOT NULL UNIQUE,
    request_attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (request_attempt_count >= 0),
    status VARCHAR(20) NOT NULL CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED')),
    catalog_version VARCHAR(100),
    last_error_code VARCHAR(100),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (order_id, id),
    UNIQUE (order_id, source_message_id)
);
CREATE INDEX pricing_attempts_order_idx ON pricing_attempts (order_id, created_at DESC);

CREATE TABLE pricing_results (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL,
    pricing_attempt_id UUID NOT NULL UNIQUE,
    quote_id VARCHAR(80) NOT NULL UNIQUE,
    currency CHAR(3) NOT NULL CHECK (currency = 'INR'),
    catalog_version VARCHAR(100) NOT NULL CHECK (length(btrim(catalog_version)) BETWEEN 1 AND 100),
    total_paise BIGINT NOT NULL CHECK (total_paise > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (order_id, id),
    FOREIGN KEY (order_id, pricing_attempt_id) REFERENCES pricing_attempts(order_id, id) ON DELETE RESTRICT
);
CREATE INDEX pricing_results_order_idx ON pricing_results (order_id, created_at DESC);

CREATE TABLE pricing_result_lines (
    pricing_result_id UUID NOT NULL REFERENCES pricing_results(id) ON DELETE RESTRICT,
    order_id UUID NOT NULL,
    line_number INTEGER NOT NULL CHECK (line_number > 0),
    sku VARCHAR(100) NOT NULL CHECK (length(btrim(sku)) BETWEEN 1 AND 100),
    quantity BIGINT NOT NULL CHECK (quantity > 0),
    unit_price_paise BIGINT NOT NULL CHECK (unit_price_paise > 0),
    line_total_paise BIGINT NOT NULL CHECK (line_total_paise > 0),
    PRIMARY KEY (pricing_result_id, line_number),
    FOREIGN KEY (order_id, pricing_result_id) REFERENCES pricing_results(order_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (order_id, line_number) REFERENCES order_items(order_id, line_number) ON DELETE RESTRICT,
    CHECK (unit_price_paise <= 9223372036854775807 / quantity),
    CHECK (line_total_paise = unit_price_paise * quantity)
);
CREATE INDEX pricing_result_lines_order_idx ON pricing_result_lines (order_id, line_number);

-- +goose Down
DROP INDEX pricing_result_lines_order_idx;
DROP TABLE pricing_result_lines;
DROP INDEX pricing_results_order_idx;
DROP TABLE pricing_results;
DROP INDEX pricing_attempts_order_idx;
DROP TABLE pricing_attempts;
