
-- +goose Up
ALTER TABLE processed_messages DROP CONSTRAINT processed_messages_status_check;
ALTER TABLE processed_messages ADD CONSTRAINT processed_messages_status_check
    CHECK (status IN ('RECEIVED', 'PROCESSING', 'RETRY_PENDING', 'COMPLETED', 'FAILED', 'QUARANTINED'));

CREATE TABLE consumer_quarantine (
    consumer_name VARCHAR(100) NOT NULL,
    topic VARCHAR(249) NOT NULL,
    partition_id INTEGER NOT NULL CHECK (partition_id >= 0),
    offset_id BIGINT NOT NULL CHECK (offset_id >= 0),
    message_key BYTEA,
    raw_payload BYTEA NOT NULL CHECK (octet_length(raw_payload) <= 1048576),
    payload_hash BYTEA NOT NULL CHECK (octet_length(payload_hash) = 32),
    reason_code VARCHAR(100) NOT NULL,
    reason_detail VARCHAR(1000) NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, topic, partition_id, offset_id)
);
CREATE INDEX consumer_quarantine_created_idx ON consumer_quarantine (quarantined_at);

-- +goose Down
DROP INDEX consumer_quarantine_created_idx;
DROP TABLE consumer_quarantine;
ALTER TABLE processed_messages DROP CONSTRAINT processed_messages_status_check;
ALTER TABLE processed_messages ADD CONSTRAINT processed_messages_status_check
    CHECK (status IN ('RECEIVED', 'PROCESSING', 'RETRY_PENDING', 'COMPLETED', 'FAILED'));
