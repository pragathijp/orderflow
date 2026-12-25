-- +goose Up
ALTER TABLE inventory_reservation_attempts
    ADD COLUMN pricing_result_id UUID,
    ADD COLUMN currency CHAR(3),
    ADD COLUMN total_paise BIGINT,
    ADD COLUMN identity_hash BYTEA,
    ADD CONSTRAINT inventory_reservation_identity_currency_check
        CHECK (currency IS NULL OR currency = 'INR'),
    ADD CONSTRAINT inventory_reservation_total_check
        CHECK (total_paise IS NULL OR total_paise > 0),
    ADD CONSTRAINT inventory_reservation_identity_hash_check
        CHECK (identity_hash IS NULL OR octet_length(identity_hash) = 32),
    ADD CONSTRAINT inventory_reservation_identity_complete_check
        CHECK (
            (pricing_result_id IS NULL AND currency IS NULL AND total_paise IS NULL AND identity_hash IS NULL)
            OR
            (pricing_result_id IS NOT NULL AND currency = 'INR' AND total_paise > 0 AND identity_hash IS NOT NULL)
        ),
    ADD CONSTRAINT inventory_reservation_pricing_result_fk
        FOREIGN KEY (order_id, pricing_result_id)
        REFERENCES pricing_results(order_id, id)
        ON DELETE RESTRICT;

-- +goose Down
DO $$
BEGIN
    RAISE EXCEPTION '000012_inventory_reservation_identity.sql is forward-only; use a reviewed forward migration for any future schema change';
END
$$;
