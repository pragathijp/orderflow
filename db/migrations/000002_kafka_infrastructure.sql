-- +goose Up
ALTER TABLE outbox_events
    ADD COLUMN claim_token UUID,
    ADD COLUMN claim_expires_at TIMESTAMPTZ,
    ADD CONSTRAINT outbox_claim_lease_consistent
        CHECK ((claim_token IS NULL) = (claim_expires_at IS NULL));

CREATE INDEX outbox_events_claimable_idx
    ON outbox_events (claim_expires_at, created_at, id)
    WHERE published_at IS NULL;

CREATE INDEX outbox_events_aggregate_order_idx
    ON outbox_events (aggregate_type, aggregate_id, aggregate_version, created_at, id)
    WHERE published_at IS NULL;

CREATE TABLE processed_messages (
    consumer_name VARCHAR(100) NOT NULL,
    message_id UUID NOT NULL,
    event_type VARCHAR(200) NOT NULL,
    schema_version INTEGER NOT NULL CHECK (schema_version > 0),
    aggregate_type VARCHAR(100) NOT NULL,
    aggregate_id UUID NOT NULL,
    aggregate_version BIGINT NOT NULL CHECK (aggregate_version > 0),
    correlation_id UUID NOT NULL,
    causation_id UUID,
    payload JSONB NOT NULL,
    payload_hash BYTEA NOT NULL CHECK (octet_length(payload_hash) = 32),
    status VARCHAR(20) NOT NULL CHECK (status IN ('RECEIVED', 'PROCESSING', 'RETRY_PENDING', 'COMPLETED', 'FAILED')),
    claim_token UUID,
    lease_expires_at TIMESTAMPTZ,
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at TIMESTAMPTZ,
    last_error TEXT,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    CHECK ((status = 'PROCESSING') = (claim_token IS NOT NULL AND lease_expires_at IS NOT NULL)),
    PRIMARY KEY (consumer_name, message_id)
);

CREATE INDEX processed_messages_claimable_idx
    ON processed_messages (consumer_name, status, next_attempt_at, lease_expires_at, received_at);

-- +goose Down
DROP INDEX processed_messages_claimable_idx;
DROP TABLE processed_messages;
DROP INDEX outbox_events_aggregate_order_idx;
DROP INDEX outbox_events_claimable_idx;
ALTER TABLE outbox_events
    DROP CONSTRAINT outbox_claim_lease_consistent,
    DROP COLUMN claim_token,
    DROP COLUMN claim_expires_at;
