# Notification infrastructure — Task 3

This document describes the durable PostgreSQL-to-RabbitMQ notification pipeline implemented for OrderFlow Task 3:

```text
PostgreSQL -> Notification Outbox (notification_outbox) -> Notification Relay -> RabbitMQ -> Notification Worker (Task 4) -> SMTP/Mailpit
```

At-least-once delivery is the contract across PostgreSQL and RabbitMQ. Exactly-once publication and exactly-once email delivery are not claimed.

## Recipient decision: `notification_email` vs `customer_reference`

`customer_reference` on `orders` is an optional opaque identifier (for example `"cust-7"` or `"customer-123"`). It is **not** assumed to be an email address.

To keep existing callers and idempotency hashes backward-compatible:

- Added optional `notification_email` (`VARCHAR(254) NULL`) to `orders` via Goose migration `db/migrations/000013_notification_infrastructure.sql`.
- Added optional `NotificationEmail string` (`json:"notification_email,omitempty"`) to `domain.CreateOrder`. Because of `omitempty`, requests that omit `notification_email` produce the exact same canonical request hash as before.
- `order-api` trims whitespace, lowercases the domain portion, and validates plain single email syntax (rejecting display names, comments, whitespace, control characters, invalid labels, or values > 254 characters) using `notificationcontract.NormalizeAndValidateEmail`. Invalid values return `400 Bad Request`.
- Empty or omitted `notification_email` is stored as `NULL`.
- `notification_email` is **not** added to `order.created` Kafka events or `GET /v1/orders/{id}` responses to preserve existing contracts and minimize unnecessary PII exposure.
- During inventory finalization, if `orders.notification_email` is `NULL`, no `notification_outbox` row is created (a debug log notes the skipped intent). `customer_reference` is never used as an email address.
- `notification_email` is never logged by the relay or publisher.

## Database schema (`000013_notification_infrastructure.sql`)

The migration provides both `-- +goose Up` and `-- +goose Down`.

`notification_outbox` stores durable notification publication intents:

- `id UUID PRIMARY KEY`: deterministic UUID v5 derived from `(order_id, aggregate_version, notification_type)` via `domain.DeriveNotificationID`. Every retry/republish preserves the exact same stable ID.
- `order_id UUID NOT NULL REFERENCES orders(id) ON DELETE RESTRICT`.
- `event_id UUID NOT NULL REFERENCES outbox_events(id) ON DELETE RESTRICT`.
- `event_type VARCHAR(100) NOT NULL`: `'inventory.reserved'` or `'inventory.failed'`.
- `aggregate_version BIGINT NOT NULL`: `5` for `inventory.reserved`, `4` for `inventory.failed`.
- `correlation_id UUID NOT NULL`.
- `notification_type VARCHAR(100) NOT NULL`: `'order.confirmed.email.v1'` or `'order.failed.inventory.email.v1'`.
- `recipient_email VARCHAR(254) NOT NULL`: validated normalized recipient copied inside the finalization transaction.
- `payload JSONB NOT NULL`: validated `domain.NotificationMessage` JSON object.
- `status VARCHAR(20) NOT NULL`: `'PENDING'`, `'PUBLISHING'`, or `'PUBLISHED'`.
- `attempt_count INTEGER NOT NULL DEFAULT 0`.
- `claim_token UUID`, `claim_expires_at TIMESTAMPTZ`: enforced consistent with `status = 'PUBLISHING'`.
- `next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now()`: durable retry schedule.
- `last_error TEXT`: bounded (1000-byte) error summary from the latest failed publish attempt.
- `created_at`, `updated_at`, `published_at`: `published_at IS NOT NULL` is enforced iff `status = 'PUBLISHED'`.

Uniqueness constraints:

- `UNIQUE (event_id, notification_type)`
- `UNIQUE (order_id, aggregate_version, notification_type)`

Indexes:

- Partial index `notification_outbox_claimable_idx` on `(status, next_attempt_at, claim_expires_at, created_at, id) WHERE status IN ('PENDING', 'PUBLISHING')`.
- Partial index `notification_outbox_order_order_idx` on `(order_id, aggregate_version, created_at, id) WHERE status IN ('PENDING', 'PUBLISHING')` for per-order ordering checks.
- Index `notification_outbox_order_idx` on `(order_id, created_at DESC)`.

## Transactional creation

Inside `InventoryRepository.FinalizeSuccessTx` and `InventoryRepository.FinalizeFailureTx`, the `notification_outbox` row is inserted inside the **same PostgreSQL transaction** as:

1. Order state transition (`PRICED -> INVENTORY_RESERVED -> CONFIRMED` or `PRICED -> FAILED`).
2. `outbox_events` insert (`inventory.reserved` or `inventory.failed`).
3. `processed_messages` terminal status update (executed by `Inbox.Complete` / `Inbox.Fail`).

If the `notification_outbox` insert fails, the entire transaction rolls back cleanly.

## RabbitMQ topology and routing

All broker resources are declared idempotently as durable on connect:

| Resource | Type / Args | Name (default) |
|---|---|---|
| Main exchange | `topic`, durable | `orderflow.notifications` |
| Main queue | durable, DLX=`orderflow.notifications.dlx`, DLX routing key=`notification.email.dlq` | `notification.email.v1` |
| Main binding | binding key `notification.email.#` | `orderflow.notifications` -> `notification.email.v1` |
| Dead-letter exchange | `direct`, durable | `orderflow.notifications.dlx` |
| Dead-letter queue | durable | `notification.email.dlq` |
| DLQ binding | routing key `notification.email.dlq` | `orderflow.notifications.dlx` -> `notification.email.dlq` |

Routing keys:

- `order.confirmed.email.v1` -> `notification.email.order.confirmed.v1`
- `order.failed.inventory.email.v1` -> `notification.email.order.failed.inventory.v1`

## Publisher guarantees and recovery

`internal/platform/rabbitmq.ConfirmPublisher`:

- Uses `github.com/rabbitmq/amqp091-go` (`v1.17.0`).
- Publishes with `DeliveryMode: amqp.Persistent` and `mandatory: true`.
- Uses publisher confirms (`ch.Confirm(false)` and `PublishWithDeferredConfirmWithContext`).
- Detects unroutable messages via `basic.return`, draining returns after confirmation so a `basic.return` racing with `basic.ack` is never silently ignored.
- Returns `ErrUnroutable` for unroutable messages (without tearing down a healthy session) and `ErrPublishNacked` on negative broker acknowledgement.
- Applies bounded `DialTimeout` and `PublishTimeout` to every connection and publish.
- Closes and resets the session on transport/channel/timeout failures so subsequent polls reconnect cleanly after RabbitMQ outages.
- Marks `notification_outbox.status = 'PUBLISHED'` only after `Publish` returns `nil` and only if the caller still owns an unexpired `claim_token` (`claim_expires_at > now()`).
- Schedules durable retries (`status = 'PENDING'`, `next_attempt_at`, bounded `last_error`) with capped exponential backoff and jitter on publish failure.
- Preserves per-order ordering in `ClaimNotificationOutbox` (`NOT EXISTS` an earlier `PENDING`/`PUBLISHING` row for the same `order_id`).
- Recovers crashed workers automatically when `claim_expires_at <= now()`.

## Configuration

| Environment variable | Default | Constraints |
|---|---|---|
| `ORDERFLOW_RABBITMQ_URL` | `amqp://guest:guest@127.0.0.1:5672/` | Valid `amqp://` or `amqps://` URL; never logged or echoed in errors |
| `ORDERFLOW_RABBITMQ_EXCHANGE` | `orderflow.notifications` | Non-empty |
| `ORDERFLOW_RABBITMQ_QUEUE` | `notification.email.v1` | Non-empty |
| `ORDERFLOW_RABBITMQ_BINDING_KEY` | `notification.email.#` | Non-empty |
| `ORDERFLOW_RABBITMQ_DLX` | `orderflow.notifications.dlx` | Non-empty |
| `ORDERFLOW_RABBITMQ_DLQ` | `notification.email.dlq` | Non-empty |
| `ORDERFLOW_RABBITMQ_DLQ_ROUTING_KEY` | `notification.email.dlq` | Non-empty |
| `ORDERFLOW_RABBITMQ_DIAL_TIMEOUT` | `5s` | `10ms` to `2m` |
| `ORDERFLOW_RABBITMQ_PUBLISH_TIMEOUT` | `5s` | `10ms` to `2m` |
| `ORDERFLOW_NOTIFICATION_RELAY_BATCH_SIZE` | `50` | `1` to `1000` |
| `ORDERFLOW_NOTIFICATION_RELAY_POLL_INTERVAL` | `1s` | `10ms` to `1m` |
| `ORDERFLOW_NOTIFICATION_CLAIM_LEASE` | `10m` | Must cover `batch * (publish_timeout + db_query_timeout) + db_query_timeout` |
| `ORDERFLOW_NOTIFICATION_RETRY_BASE_DELAY` | `1s` | `> 0` and `<= 1h` |
| `ORDERFLOW_NOTIFICATION_RETRY_MAX_DELAY` | `1m` | `>= base` and `<= 24h` |
| `ORDERFLOW_NOTIFICATION_SHUTDOWN_TIMEOUT` | `30s` | `> 0` and `<= 10m` |
| `ORDERFLOW_DB_QUERY_TIMEOUT` | `3s` | `> 0` and `<= 2m` |

## Limitations and Task 4 scope

- **Duplicate publication window:** If RabbitMQ confirms a message and the relay crashes before `MarkNotificationPublished` commits (or the DB commit fails/times out), the expired lease will be reclaimed and the same `notification_id` will be republished. This is expected at-least-once behavior.
- **Single-node local broker:** A single RabbitMQ instance is not highly available.
- **No Compose/K8s manifests in repository:** Docker Compose and Kubernetes manifests are not currently tracked in this repository, so none were modified.
- **Task 4 (Notification Worker) remaining work:**
  - `notifications` / `notification_attempts` / `notification_dlq_outbox` tables and Goose migration.
  - RabbitMQ consumer with bounded prefetch and manual ack.
  - Durable deduplication and processing lease keyed by stable `notification_id`.
  - SMTP adapter targeting local Mailpit (outside DB transactions).
  - Retry scheduling and DLQ outbox relay for exhausted/permanent notification failures.
  - Reconciliation checks for `FAILED` notifications and unpublished `notification_dlq_outbox` rows.
