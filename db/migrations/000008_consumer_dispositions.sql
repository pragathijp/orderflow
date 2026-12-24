-- +goose Up
-- A disposition is a durable non-success reason tied to the existing inbox row.
-- QUARANTINED is already an allowed terminal inbox status (migration 000004).
CREATE TABLE consumer_dispositions (
    consumer_name VARCHAR(100) NOT NULL,
    message_id UUID NOT NULL,
    reason VARCHAR(100) NOT NULL CHECK (reason IN ('unsupported_currency')),
    observed_currency VARCHAR(3) NOT NULL
        CHECK (observed_currency ~ '^[A-Z]{3}$' AND observed_currency <> 'INR'),
    detail VARCHAR(1000) NOT NULL CHECK (length(btrim(detail)) > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, message_id),
    FOREIGN KEY (consumer_name, message_id)
        REFERENCES processed_messages (consumer_name, message_id)
        ON DELETE RESTRICT
);

CREATE INDEX consumer_dispositions_created_idx ON consumer_dispositions (created_at);

-- +goose Down
DO $$
BEGIN
    RAISE EXCEPTION '000008_consumer_dispositions.sql is forward-only; use a reviewed forward migration for any future schema change';
END
$$;
