-- +goose Up
ALTER TABLE pricing_attempts
    ADD COLUMN dispatch_claim_token UUID,
    ADD CONSTRAINT pricing_attempts_dispatch_claim_consistent_check
        CHECK ((dispatch_in_flight AND dispatch_claim_token IS NOT NULL) OR (NOT dispatch_in_flight AND dispatch_claim_token IS NULL));

-- +goose Down
DO $$
BEGIN
    RAISE EXCEPTION '000006_pricing_dispatch_claim.sql is forward-only; use a reviewed forward migration for any future schema change';
END
$$;
