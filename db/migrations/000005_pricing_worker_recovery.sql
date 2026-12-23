-- +goose Up
-- Preserve existing B1 quarantine rows while raising the complete-payload bound.
ALTER TABLE consumer_quarantine
    DROP CONSTRAINT consumer_quarantine_raw_payload_check,
    ADD COLUMN original_payload_size BIGINT;

UPDATE consumer_quarantine
SET original_payload_size = octet_length(raw_payload);

ALTER TABLE consumer_quarantine
    ALTER COLUMN original_payload_size SET NOT NULL,
    ADD CONSTRAINT consumer_quarantine_raw_payload_size_check
        CHECK (octet_length(raw_payload) <= 2097152),
    ADD CONSTRAINT consumer_quarantine_original_payload_size_check
        CHECK (original_payload_size = octet_length(raw_payload) AND original_payload_size <= 2097152);

-- Existing PENDING/SUCCEEDED/FAILED attempt rows and dispatch counts are preserved.
ALTER TABLE pricing_attempts
    DROP CONSTRAINT pricing_attempts_status_check,
    ADD COLUMN response_payload JSONB,
    ADD COLUMN terminal_failure_code VARCHAR(100),
    ADD COLUMN dispatch_in_flight BOOLEAN NOT NULL DEFAULT false,
    ADD CONSTRAINT pricing_attempts_status_check
        CHECK (status IN ('PENDING', 'RESPONSE_READY', 'FAILURE_READY', 'SUCCEEDED', 'FAILED')),
    ADD CONSTRAINT pricing_attempts_outcome_consistent_check
        CHECK (
            (status = 'PENDING' AND response_payload IS NULL AND terminal_failure_code IS NULL)
            OR (status = 'RESPONSE_READY' AND response_payload IS NOT NULL AND jsonb_typeof(response_payload) = 'object' AND terminal_failure_code IS NULL)
            OR (status = 'FAILURE_READY' AND response_payload IS NULL AND terminal_failure_code IS NOT NULL AND length(btrim(terminal_failure_code)) BETWEEN 1 AND 100)
            OR (status = 'SUCCEEDED' AND terminal_failure_code IS NULL AND (response_payload IS NULL OR jsonb_typeof(response_payload) = 'object'))
            OR (status = 'FAILED' AND response_payload IS NULL)
        ),
    ADD CONSTRAINT pricing_attempts_dispatch_state_check
        CHECK (NOT dispatch_in_flight OR status = 'PENDING');

-- +goose Down
DO $$
BEGIN
    RAISE EXCEPTION '000005_pricing_worker_recovery.sql is forward-only; use a reviewed forward migration for any future schema change';
END
$$;
