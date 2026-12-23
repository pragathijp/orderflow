-- +goose Up
-- Quarantine retains bounded prefixes but records the complete original lengths
-- and hashes. Existing rows contain complete bytes, so they migrate as untruncated.
ALTER TABLE consumer_quarantine
    DROP CONSTRAINT consumer_quarantine_raw_payload_size_check,
    DROP CONSTRAINT consumer_quarantine_original_payload_size_check,
    ADD COLUMN payload_truncated BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN original_key_size BIGINT,
    ADD COLUMN key_truncated BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN key_hash BYTEA;

UPDATE consumer_quarantine
SET original_key_size = COALESCE(octet_length(message_key), 0);

ALTER TABLE consumer_quarantine
    ALTER COLUMN original_key_size SET NOT NULL,
    ADD CONSTRAINT consumer_quarantine_payload_prefix_size_check
        CHECK (octet_length(raw_payload) <= 2097152 AND original_payload_size >= octet_length(raw_payload)),
    ADD CONSTRAINT consumer_quarantine_payload_truncation_consistent_check
        CHECK (payload_truncated = (original_payload_size > octet_length(raw_payload))),
    ADD CONSTRAINT consumer_quarantine_key_prefix_size_check
        CHECK (COALESCE(octet_length(message_key), 0) <= 2097152 AND original_key_size >= COALESCE(octet_length(message_key), 0)),
    ADD CONSTRAINT consumer_quarantine_key_truncation_consistent_check
        CHECK (key_truncated = (original_key_size > COALESCE(octet_length(message_key), 0))),
    ADD CONSTRAINT consumer_quarantine_key_hash_check
        CHECK (key_hash IS NULL OR octet_length(key_hash) = 32),
    ADD CONSTRAINT consumer_quarantine_truncated_key_hash_check
        CHECK (NOT key_truncated OR key_hash IS NOT NULL),
    ADD CONSTRAINT consumer_quarantine_oversized_reason_check
        CHECK (NOT (payload_truncated OR key_truncated) OR reason_code = 'oversized_record');

-- +goose Down
DO $$
BEGIN
    RAISE EXCEPTION '000007_oversized_quarantine.sql is forward-only; use a reviewed forward migration for any future schema change';
END
$$;
