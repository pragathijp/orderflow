-- +goose Up
ALTER TABLE inventory_reservation_lines
    ADD CONSTRAINT inventory_reservation_line_sku_trimmed_check
        CHECK (length(btrim(sku)) BETWEEN 1 AND 100 AND btrim(sku) = sku),
    ADD CONSTRAINT inventory_reservation_line_snapshot_check
        CHECK (
            (outcome = 'RESERVED'
                AND available_before - available_after = quantity_requested
                AND reserved_after - reserved_before = quantity_requested)
            OR
            (outcome = 'INSUFFICIENT_STOCK'
                AND available_before = available_after
                AND reserved_before = reserved_after)
        );

-- +goose Down
DO $$
BEGIN
    RAISE EXCEPTION '000010_inventory_reservation_constraints.sql is forward-only; use a reviewed forward migration for any future schema change';
END
$$;
