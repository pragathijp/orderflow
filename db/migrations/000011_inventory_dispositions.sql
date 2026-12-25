-- +goose Up
ALTER TABLE consumer_dispositions
    DROP CONSTRAINT consumer_dispositions_reason_check,
    DROP CONSTRAINT consumer_dispositions_observed_currency_check,
    ADD CONSTRAINT consumer_dispositions_reason_check
        CHECK (reason IN ('unsupported_currency', 'invalid_pricing_completed')),
    ADD CONSTRAINT consumer_dispositions_observed_currency_check
        CHECK (
            (reason = 'unsupported_currency'
                AND observed_currency ~ '^[A-Z]{3}$'
                AND observed_currency <> 'INR')
            OR
            (reason = 'invalid_pricing_completed'
                AND observed_currency = 'INR')
        );

-- +goose Down
DO $$
BEGIN
    RAISE EXCEPTION '000011_inventory_dispositions.sql is forward-only; use a reviewed forward migration for any future schema change';
END
$$;
