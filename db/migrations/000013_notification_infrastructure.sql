-- +goose Up
ALTER TABLE orders
    ADD COLUMN notification_email VARCHAR(254),
    ADD CONSTRAINT orders_notification_email_valid
        CHECK (
            notification_email IS NULL
            OR (
                char_length(notification_email) BETWEEN 3 AND 254
                AND btrim(notification_email) = notification_email
                AND position('@' IN notification_email) > 1
                AND position('@' IN substring(notification_email FROM position('@' IN notification_email) + 1)) = 0
                AND position('.' IN substring(notification_email FROM position('@' IN notification_email) + 1)) > 1
                AND right(notification_email, 1) <> '.'
                AND notification_email !~ '[[:space:][:cntrl:]]'
            )
        );

CREATE TABLE notification_outbox (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES orders(id) ON DELETE RESTRICT,
    event_id UUID NOT NULL REFERENCES outbox_events(id) ON DELETE RESTRICT,
    event_type VARCHAR(100) NOT NULL CHECK (
        event_type IN ('inventory.reserved', 'inventory.failed')
    ),
    aggregate_version BIGINT NOT NULL CHECK (aggregate_version >= 1),
    correlation_id UUID NOT NULL,
    notification_type VARCHAR(100) NOT NULL CHECK (
        notification_type IN ('order.confirmed.email.v1', 'order.failed.inventory.email.v1')
    ),
    recipient_email VARCHAR(254) NOT NULL CHECK (
        char_length(recipient_email) BETWEEN 3 AND 254
        AND btrim(recipient_email) = recipient_email
        AND position('@' IN recipient_email) > 1
        AND position('@' IN substring(recipient_email FROM position('@' IN recipient_email) + 1)) = 0
        AND position('.' IN substring(recipient_email FROM position('@' IN recipient_email) + 1)) > 1
        AND right(recipient_email, 1) <> '.'
        AND recipient_email !~ '[[:space:][:cntrl:]]'
    ),
    payload JSONB NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING' CHECK (
        status IN ('PENDING', 'PUBLISHING', 'PUBLISHED')
    ),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    claim_token UUID,
    claim_expires_at TIMESTAMPTZ,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    CONSTRAINT notification_outbox_event_unique UNIQUE (event_id, notification_type),
    CONSTRAINT notification_outbox_order_type_version_unique UNIQUE (order_id, aggregate_version, notification_type),
    CONSTRAINT notification_outbox_claim_lease_consistent CHECK (
        (status = 'PUBLISHING') = (claim_token IS NOT NULL AND claim_expires_at IS NOT NULL)
    ),
    CONSTRAINT notification_outbox_published_consistent CHECK (
        (status = 'PUBLISHED') = (published_at IS NOT NULL)
    ),
    CONSTRAINT notification_outbox_payload_object CHECK (jsonb_typeof(payload) = 'object')
);

CREATE INDEX notification_outbox_claimable_idx
    ON notification_outbox (status, next_attempt_at, claim_expires_at, created_at, id)
    WHERE status IN ('PENDING', 'PUBLISHING');

CREATE INDEX notification_outbox_order_order_idx
    ON notification_outbox (order_id, aggregate_version, created_at, id)
    WHERE status IN ('PENDING', 'PUBLISHING');

CREATE INDEX notification_outbox_order_idx
    ON notification_outbox (order_id, created_at DESC);

-- +goose Down
DROP INDEX IF EXISTS notification_outbox_order_idx;
DROP INDEX IF EXISTS notification_outbox_order_order_idx;
DROP INDEX IF EXISTS notification_outbox_claimable_idx;
DROP TABLE IF EXISTS notification_outbox;
ALTER TABLE orders
    DROP CONSTRAINT IF EXISTS orders_notification_email_valid,
    DROP COLUMN IF EXISTS notification_email;
