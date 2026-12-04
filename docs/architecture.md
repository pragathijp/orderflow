# OrderFlow architecture (proposed)

**Status:** target architecture for the project, with the Task 1.1.1 order API and Task 1.1.2 Kafka event infrastructure now present in the repository. This does not claim running infrastructure or runtime verification. Accepted decisions are identified in `engineering-decisions.md`; remaining technology, topology and business worker details are proposed or unresolved. The architecture is intended for a local Docker Desktop Kubernetes environment and later fault-injection exercises.

## System overview

OrderFlow accepts an order synchronously only through durable PostgreSQL persistence. It returns `202 Accepted` once the order and its `order.created` outbox row commit; pricing, stock reservation, and notification proceed asynchronously. PostgreSQL is the source of truth. Kafka carries order lifecycle events, while RabbitMQ carries notification delivery jobs. Redis is an optimization and a bounded, expiring coordination aid; it is never the authority for order state or stock.

```mermaid
flowchart LR
  C[Client] --> A[order-api]
  A -->|transaction: order + items + outbox| P[(PostgreSQL)]
  P -->|outbox relay| K[(Kafka)]
  K -->|order.created| W[pricing-worker]
  W -->|bounded HTTP, timeout/retry| M[mock-external-api]
  W -->|price result + outbox| P
  P -->|outbox relay| K
  K -->|pricing.completed| I[inventory-worker]
  I -->|conditional reservation + outboxes| P
  P -->|outbox relay| K
  P -->|notification outbox relay| R[(RabbitMQ)]
  R --> N[notification-service]
  N -->|SMTP| MP[Mailpit]
  P -->|notification DLQ outbox relay| DLQ[(RabbitMQ notification DLQ)]
  A -. cache / idempotency / rate limit .-> D[(Redis)]
  A -->|read status| P
  W -->|read pricing rules/cache, if enabled| D
  A -. metrics .-> PR[Prometheus]
  W -. metrics .-> PR
  I -. metrics .-> PR
  N -. metrics .-> PR
```

The inventory worker starts reservation only after pricing completes. This makes the priced amount available before reservation and avoids reserving stock for an order that cannot be priced. Each service owns its process and deployment. They use one local PostgreSQL cluster initially, with logical table ownership and least-privilege roles as a design goal; this is not database-per-service isolation or an HA database topology.

## Service boundaries

| Service | Owns / consumes | Publishes / dependencies |
|---|---|---|
| `order-api` | HTTP order submission and status reads; validates bounded request sizes and input; creates order, item, idempotency, and `order.created` outbox records atomically. | Reads/writes PostgreSQL; Redis for optional idempotency acceleration and rate limiting; outbox relay publishes Kafka. Does not wait for workers. |
| `pricing-worker` | Consumes `order.created`; obtains an external quote and records an immutable order price result. | Calls `mock-external-api` using bounded HTTP concurrency, timeout, retry budget, and circuit breaker; writes pricing result plus `pricing.completed` or `pricing.failed` event atomically to PostgreSQL; outbox relay publishes Kafka. |
| `inventory-worker` | Consumes `pricing.completed`; reserves all order lines atomically and records inventory outcome. | PostgreSQL conditional stock updates and reservation ledger; writes `inventory.reserved`/`inventory.failed`, and when appropriate `order.confirmed`, plus a notification job outbox in the same transaction. A relay publishes lifecycle events to Kafka and notification jobs to RabbitMQ. |
| `notification-service` | Consumes durable RabbitMQ notification jobs; records delivery attempts and suppresses duplicate sends by stable notification ID. | PostgreSQL notification records; SMTP to local Mailpit only. It does not call a real email provider. |
| `mock-external-api` | Deterministic local HTTP dependency for pricing; configurable latency, response codes, and failure modes for exercises. | HTTP only; no production third-party integration or durable order state. |

Prometheus scrapes a bounded `/metrics` endpoint per service. Health endpoints distinguish liveness from readiness. Logs use structured fields and never include secrets or full sensitive payloads.

## Communication and delivery

1. The API validates and inserts an idempotent request, order, items, and outbox event in one PostgreSQL transaction. It returns the stable order ID and `202` after commit. If PostgreSQL is unavailable, it returns a retryable service error and does not claim acceptance.
2. The Task 1.1.2 polling relay claims bounded rows in a short `FOR UPDATE SKIP LOCKED` transaction, sets a claim token/lease, then commits before Kafka I/O. It publishes with the aggregate ID as key and all-in-sync-replica acknowledgement; only a conditional update with the still-current unexpired token marks the row published. A crash or ambiguous publish/mark result can republish after lease recovery; the event is not lost and consumer inboxes handle duplicates.
3. Pricing consumes `order.created`, calls the mock service with a deadline, and commits the result and next event atomically. Retryable dependency failures are retried with capped exponential backoff and jitter within a bounded attempt/time budget; exhaustion emits `pricing.failed`. Non-retryable validation failures fail promptly.
4. Inventory consumes `pricing.completed`, then reserves all lines in a transaction. A conditional update (`available_quantity >= requested`) prevents overselling. The transaction writes reservation rows, adjusts stock, and creates outcome events and notification outbox records. A missing/insufficient item fails the whole reservation with no partial stock changes.
5. The notification outbox relay publishes persistent RabbitMQ messages and marks them sent after publisher confirmation and routing success. The notification consumer acknowledges only after a durable terminal outcome or durable retry handoff. Permanent/exhausted notification failure first commits PostgreSQL `FAILED` and a `notification_dlq_outbox` row atomically; a separate relay publishes the DLQ record and marks that outbox delivered only after publisher confirmation and routing success. A crash between those steps is recovered by replaying the outbox and reconciling it; duplicate DLQ publication is possible. SMTP success followed by a crash before recording success can cause a duplicate email; SMTP is not transactionally coupled to PostgreSQL.

At-least-once delivery is the target across both brokers. No component claims exactly-once external side effects. Receipt or claim is not completion. The implemented Task 1.1.2 Kafka adapter first commits a durable `RECEIVED` inbox row (or verifies an identical duplicate), then commits the Kafka offset; from that point PostgreSQL, not Kafka redelivery, owns recovery. A recovery scanner must claim `RECEIVED`, due `RETRY_PENDING`, or expired `PROCESSING` rows. A future worker's terminal marker, business result, and resulting outbox events must commit atomically. A RabbitMQ delivery may be acknowledged after terminal state or after a durable retry handoff. External calls occur outside database transactions and use stable idempotency keys where supported.

Long-running consumers persist claims with owner/token, lease expiry, attempt count, and status. Claims are acquired or reclaimed atomically; lease renewal is conditional on the owner token. After expiry another pod may reclaim work. A redelivery that finds another unexpired claim must not repeat the external call or commit the offset as complete; it is deferred until expiry or until durable retry ownership is transferred. A stale worker's conditional commit fails unless it still owns the claim. Retryable errors schedule durable retry state; permanent/exhausted errors record a terminal outcome and failure event atomically.

### Pricing worker crash recovery

The pricing inbox is keyed by consumer and Kafka event ID and records `RECEIVED`, `PROCESSING`, `RETRY_PENDING`, `COMPLETED`, or `FAILED`, along with lease owner/expiry, attempt metadata, next-attempt time, and external idempotency key. Kafka offset commit follows either a durable terminal outcome or a durable `RETRY_PENDING` transaction that transfers responsibility to a scanner/scheduler; retry-pending work is never treated as completed or forgotten.

1. **Crash before external API call:** the claim remains until lease expiry. Redelivery or recovery scanner reclaims it and calls pricing; no result is marked complete. If a retryable failure was already durably scheduled and the Kafka offset committed, the scanner owns recovery.
2. **Crash during external API call:** whether the request arrived may be unknown. Recovery retries with the same key for the logical pricing attempt (for example, `pricing:{order_id}:{pricing_attempt_id}`); transport retries retain this attempt ID. An API honoring idempotency returns the same operation/result. Otherwise duplicate external work is possible and must be safe/read-only or explicitly tolerated.
3. **Crash after response, before DB commit:** the response is not durable; recovery repeats with the same key. One PostgreSQL transaction stores the pricing result, marks inbox `COMPLETED`, advances the order under a guarded aggregate version, and inserts `pricing.completed` or terminal `pricing.failed` into the outbox.
4. **Crash after DB commit, before Kafka offset commit:** Kafka redelivers. The consumer sees durable `COMPLETED`, does not repeat the operation, and commits the duplicate offset. A `PROCESSING` or `RETRY_PENDING` row is never skipped this way.

The recovery scanner also finds expired claims and due retries, so recovery does not depend solely on broker redelivery timing. Lease and retry durations are proposed configuration to be set from measured dependency timeouts.

## Order lifecycle

The externally visible order state is a compact aggregate state. Detailed pricing and reservation outcomes remain separately recorded for diagnosis.

```text
PENDING -> PRICING -> PRICED -> INVENTORY_RESERVED -> CONFIRMED
   |          |         |              |                  |
   |          +---------+--------------+------------------+--> FAILED
   +-- audited operator retry from FAILED -> PENDING (new attempt/version)
```

Legal aggregate transitions are `PENDING→PRICING`, `PRICING→PRICED`, `PRICING→FAILED`, `PRICED→INVENTORY_RESERVED`, `PRICED→FAILED` (insufficient inventory or permanent inventory rejection), and `INVENTORY_RESERVED→CONFIRMED`. Reservation and confirmation are normally one transaction; `INVENTORY_RESERVED` is independently durable only if implementation later splits them. `FAILED→PENDING` is allowed only through an authorized, audited operator retry that increments aggregate version and attempt number and creates a new correlation/causation lineage. No other backward or terminal-state transition is legal.

- Pricing success commits quote, `PRICED`, inbox completion, and `pricing.completed` outbox event atomically. Inventory starts only after pricing completes because it needs a valid price and should not hold stock for an order that cannot be priced.
- Permanent pricing/business failure transitions to `FAILED` and emits `pricing.failed` atomically with inbox completion. A transient external API failure is durably recorded as `RETRY_PENDING` on pricing work; the order remains `PRICING`. Retry-budget/age exhaustion may transition to `FAILED` under the proposed policy.
- Inventory success atomically reserves all lines, transitions through `INVENTORY_RESERVED` to `CONFIRMED`, completes its inbox row, and writes lifecycle and notification outbox records. Insufficient inventory is a permanent business outcome: no partial stock changes, order becomes `FAILED`, and `inventory.failed` is emitted.
- Inventory database/broker infrastructure failure is not insufficient stock. Its transaction rolls back, the delivery is not acknowledged, and work remains retryable/reclaimable; the order remains `PRICED` until reservation commits or a terminal policy is reached.
- A duplicate completed event is acknowledged without repeating effects. A duplicate with an inbox row still `PROCESSING` is not complete; wait or reclaim only after lease expiry. Stale aggregate versions are acknowledged only after durable state confirms the event is obsolete. A conflicting future version is retried/quarantined and alerted, not silently discarded.
- Operator retry applies only to terminal `FAILED`, records actor/reason, creates a new attempt ID/version, and emits a retry command through an outbox without erasing prior history. Retrying inventory failure after insufficient stock requires confirmation that stock was replenished. Reusing a prior quote depends on unresolved quote validity policy.

Retryable infrastructure failures preserve the current business state (`PRICING` or `PRICED`) while a separate durable work record moves among `RETRY_PENDING` and `PROCESSING`. Workflow state and delivery/attempt state are distinct.

Legal transitions are enforced with conditional updates/version checks. Each order has a monotonically increasing aggregate version. Consumers ignore stale transitions and treat the same event ID as duplicate. The API exposes `GET /v1/orders/{id}` for eventual status; submission response is not a promise that downstream work has completed.

## PostgreSQL design

Proposed tables (UUID identifiers; timestamps in UTC; monetary values as integer minor units plus ISO currency; quantities as integers with domain-appropriate checks):

| Table | Purpose and constraints |
|---|---|
| `orders` | `id`, customer reference, state, currency, total minor units once priced, version, failure code, created/updated timestamps. Index `(created_at, id)` and operational state/time index for stuck-order scans. |
| `order_items` | `(order_id, line_number)` primary key; SKU, quantity, unit price/result snapshot. FK to order; index SKU only if operational queries need it. |
| `inventory` | SKU primary key, nonnegative available quantity, version/updated time. Reservation uses guarded updates, never read-then-write arithmetic in application memory. |
| `inventory_reservations` | Unique `(order_id, sku)` (or line identity if duplicate SKU lines remain separate); quantity, state, creation/expiry timestamps. Supports audit and any future release/expiry policy. |
| `pricing_results` | One result per order, unique `order_id`; quoted line/total and provider response reference, status, attempt metadata. Immutable successful quote snapshot. |
| `outbox_events` | Event ID, aggregate ID/type/version, event type, schema version, JSON payload, creation/publication timestamps, attempt metadata, claim token and claim expiry. Unique `(aggregate_id, aggregate_version, event_type)` where compatible with transition model; partial indexes support oldest unpublished and expired/unclaimed work. |
| `notification_outbox` | Stable notification ID, order ID, template/type, payload reference, creation/publication time and attempts. Separate relay cursor/state from lifecycle outbox. |
| `notification_dlq_outbox` | Stable failure/DLQ message ID, notification ID, failure code, payload/reference, creation time, attempts, last error, and `published_at`. Created in the same transaction that marks the notification `FAILED`; only publisher confirmation plus routability marks it published. |
| `processed_messages` | Unique `(consumer_name, message_id)`, event metadata, JSON payload and SHA-256 raw payload hash, status (`RECEIVED`, `PROCESSING`, `RETRY_PENDING`, `COMPLETED`, `FAILED`), claim token, lease expiry, attempts, next attempt, and terminal timestamp. Identical duplicate bytes are recognized; reused IDs with different bytes are rejected. Future business effects, terminal inbox status, and resulting outbox rows commit together. Retain beyond broker replay horizon. |
| `notifications` | Unique stable notification ID, order ID, state, attempt count, last error code, sent timestamp, claim token/lease expiry, and next attempt time; minimize recipient/template data. Attempt history may be a separate append-only table. |
| `api_idempotency` | `(scope, idempotency_key)` unique, request hash, order ID/response, expiry. Persisted with order creation so Redis loss cannot create a second accepted order. |

Indexes should be driven by known queries, not added speculatively: primary/unique constraints above, unpublished outbox partial indexes, and order status/time scan index. Use migrations with forward-only reviewed changes. Keep transactions short; never hold database locks over HTTP, Kafka, RabbitMQ, or SMTP calls. Configure pgx pool limits/timeouts to the total connection budget across replicas. Batch outbox reads and item inserts; avoid N+1 item lookups. Reservation updates should use a deterministic SKU lock/update order to reduce deadlocks; retry serialization/deadlock failures with a bounded transaction retry.

## Kafka event contracts

Use a versioned envelope with fields similar to:

```json
{
  "id": "uuid",
  "type": "order.created",
  "schema_version": 1,
  "occurred_at": "RFC3339Nano UTC",
  "correlation_id": "uuid",
  "causation_id": null,
  "aggregate": {"type": "order", "id": "uuid", "version": 1},
  "data": {}
}
```

`order.created` data carries order ID, currency, and bounded item SKU/quantity lines, not credentials or unnecessary customer PII. `pricing.completed` carries order ID, pricing result reference or bounded price snapshot, currency, and aggregate version. `pricing.failed` carries stable error code, retryable flag, and attempt count. `inventory.reserved` carries order ID and reservation references; `inventory.failed` carries stable failure code. `order.confirmed` is emitted only after the confirmation transaction commits.

Proposed topic: `order.lifecycle.v1`, partition key = order ID so an order's events are ordered within a partition. Multiple topics or schema registry may be introduced if volume, retention, or compatibility needs justify them. Consumers tolerate unknown optional fields and reject unsupported major schema versions to a dead-letter/quarantine path. Schema evolution is additive within a version; incompatible changes use a new version. Correlation ID follows the request; causation ID points to the triggering event. Kafka durability settings and replication factor must match the actual local broker topology; a single local broker cannot provide broker HA.

## RabbitMQ notification contract and recovery

- Durable direct/topic exchange `orderflow.notifications`; durable queue `notification.email.v1`; dead-letter exchange/queue `orderflow.notifications.dlx` / `notification.email.dlq`.
- Persistent message contains a stable `notification_id` (derived once from order ID + notification kind/version and persisted in `notification_outbox`), `order_id`, event/correlation IDs, template key/version, locale, and only required recipient and rendering data. Every retry/redelivery preserves the same ID. Do not include secrets or full order data when a reference suffices.
- Publisher uses publisher confirms; mark the PostgreSQL notification outbox row delivered only after confirmation. Duplicate publication remains possible and is expected.
- State machine: `PENDING → PROCESSING → SENT`; retryable errors or expired claims transition to `RETRY_PENDING → PROCESSING`; permanent errors or exhausted attempt/age budget transition to PostgreSQL `FAILED`. `FAILED` does not itself mean a RabbitMQ DLQ message exists. In the same PostgreSQL transaction as `FAILED`, create a stable `notification_dlq_outbox` record. A separate publisher sends a persistent DLQ message and marks the outbox published only after broker confirmation and routability. Redrive is audited and reuses the notification ID unless content/recipient changes, which creates a new notification revision.
- Consumer uses bounded prefetch and manual acknowledgement. It atomically claims a `PENDING`/due `RETRY_PENDING` notification or reclaims an expired `PROCESSING` lease, then inserts an attempt record. Lease owner/token fences stale workers; expiry makes abandoned work recoverable. An existing `PROCESSING` inbox/notification row is not completion and must never cause a Rabbit message to be acknowledged as finished.
- SMTP runs outside PostgreSQL transactions. In a short transaction conditional on the current lease token, success sets `SENT` and sent time; retryable failure sets `RETRY_PENDING`, next-attempt time, and error class; permanent/exhausted failure sets `FAILED` and inserts `notification_dlq_outbox`. Retry timing is durable in PostgreSQL. A scheduler republishes due work through an outbox/publisher-confirm path; TTL/DLX may provide delay, but database schedule remains recovery authority. The DLQ relay publishes persistent messages with publisher confirms and mandatory routing checks; only after confirm and no unroutable return does it mark the outbox row published. The original Rabbit delivery remains unacknowledged until terminal state and DLQ outbox publication are confirmed. If the consumer crashes before DLQ publish, original delivery is redelivered and the outbox relay still owns publication. If it crashes after broker acceptance but before marking the outbox, relay republishes (possible duplicate); stable DLQ message ID allows recognition. If it crashes after marking but before acknowledging the original delivery, redelivery observes `FAILED` plus published DLQ outbox and acknowledges without repeating SMTP or creating a new failure record. Reconciliation alerts on FAILED notifications lacking a DLQ outbox, unpublished/stale DLQ outbox rows, and delivery records that disagree; PostgreSQL `FAILED` alone never proves DLQ existence.
- **Crash handling:** (1) Before SMTP: lease expires and job is reclaimed; the interrupted attempt remains recorded. (2) During SMTP: outcome may be uncertain; after expiry retry with the same notification ID and record another attempt. (3) SMTP accepted but success not committed: retry may send a duplicate because SMTP and PostgreSQL cannot share a transaction and SMTP has no universal idempotency key. Use stable message ID/order reference and provider idempotency only if supported; do not claim exactly-once email. (4) Success committed but Rabbit ack lost: redelivery sees durable `SENT`, performs no SMTP call, and acknowledges.
- Acknowledge RabbitMQ only after durable state is sufficient to recover the job: `SENT`; committed `RETRY_PENDING` plus transfer to the durable scheduler/outbox; or `FAILED` plus a corresponding `notification_dlq_outbox` confirmed as durably accepted and routable by RabbitMQ. If a delivery arrives while another unexpired lease owns the notification, do not acknowledge it as complete; defer/requeue with bounded backoff or transfer responsibility durably. If claim/attempt persistence fails, do not acknowledge. For malformed messages that cannot map to a notification row, use a separate durable quarantine/DLQ outbox keyed by source message ID; publisher confirm and routing must precede original ack. Alert on discrepancies and support controlled, audited redrive.

## Redis design

Redis is optional and may be restarted without losing correctness.

| Use | Proposed key/policy |
|---|---|
| Pricing/reference cache | `of:v1:price:{sku}:{currency}` with short configurable TTL (initial proposal 30–60 s); invalidate on price rule change where a control path exists. Cache only data whose staleness is acceptable. |
| API rate limit | `of:v1:rl:{route}:{client_bucket}` token bucket or fixed window with atomic Lua operation; configurable per-route limits and short window TTL. Trusted client identity derivation remains unresolved until auth is selected. |
| Idempotency accelerator | `of:v1:idem:{scope}:{key}` short TTL mapping to persisted request/order result. PostgreSQL unique record is authoritative; cache miss falls back to DB, cache outage does not bypass uniqueness. |

Use cache-aside and bounded Redis timeouts. On cache read failure, treat it as a miss and fetch from the authoritative source; on write failure, return the fetched value and continue. Bound concurrency to prevent a cache outage becoming a stampede. Idempotency is always enforced by PostgreSQL unique constraints and transaction; Redis is only a lookup accelerator. For rate limits, Redis atomic operations provide a shared counter only while Redis is healthy. An in-process fallback on each API replica is best-effort per replica, not a strict global limit: requests can spread across replicas, counters are not shared, and restarts reset them. Initial local policy: Redis down means cache bypass, PostgreSQL idempotency remains enforced, and conservative per-process rate limits apply with degraded-mode telemetry and documented aggregate overshoot. Bounded request/concurrency limits protect expensive endpoints. If strict global limits become required, fail closed for those routes or restore a shared limiter. Never describe local fallback as global enforcement; do not use Redis as the only idempotency guard or stock reservation lock.

## Failure behavior

| Failure | Expected behavior |
|---|---|
| PostgreSQL unavailable | API fails readiness and returns retryable errors; no accepted order without commit. Workers stop/avoid acknowledging messages until durable work commits. Outboxes retain work through broker outages. |
| Kafka unavailable | API can continue accepting orders while PostgreSQL commits, provided disk/outbox backlog bounds and policy allow it; publish retries are bounded per attempt, backlog is monitored, and admission control can pause acceptance at a configured threshold. Workers pause consumption or retain uncommitted offsets. |
| RabbitMQ unavailable | Inventory transaction still commits its notification outbox; notification retry and DLQ relays retain their outbox rows. PostgreSQL `FAILED` does not imply DLQ publication. Original deliveries remain unacked/deferred until durable handoff; backlog and discrepancies are observable. No success is reported for email delivery. |
| Redis unavailable | Cache reads become misses and writes are skipped; PostgreSQL unique constraints remain authoritative for idempotency. Apply the initial local per-process rate-limit fallback with degraded-mode telemetry and accepted aggregate overshoot; strict global enforcement is not claimed. |
| SMTP/Mailpit unavailable | Notification remains retryable, gets bounded attempts and then DLQ; order remains confirmed and status is independent of email delivery. In local tests Mailpit is the only SMTP destination. |
| Mock pricing API slow/failing | HTTP deadline, bounded worker concurrency, circuit breaker, capped retry with jitter; emit `pricing.failed` after policy exhaustion, otherwise preserve pending state for a retry. |
| Pod terminated mid-processing | Uncommitted DB transaction rolls back; Kafka offset is not committed / Rabbit message remains unacked and is redelivered. Inbox dedupe handles repeats. Outbox relays may duplicate publish after uncertain confirmation. Graceful shutdown stops intake, drains within a deadline, then closes clients. |

## Kubernetes and local availability

Production-like manifests should eventually specify at least two replicas where the local resource budget permits, readiness/liveness/startup probes, requests/limits, graceful termination, HPA on meaningful metrics, and PDBs. HPA/PDB do not make a singleton dependency highly available. Use ConfigMaps for non-secret configuration and Kubernetes Secrets for local credentials; local secrets still require careful handling. Prometheus is local monitoring. Docker Desktop Kubernetes, a laptop, and one local PostgreSQL/Kafka/RabbitMQ/Redis instance remain failure domains and may be single points of failure. Replicas of stateless Go services demonstrate process-level recovery only. Broker/database clustering and storage redundancy require separate topology and evidence before calling them highly available.

## Proposed Go layout

Keep the existing top-level scaffold and populate it only as implementation proceeds:

```text
cmd/{order-api,pricing-worker,inventory-worker,notification-service,mock-external-api}/
internal/{orderapi,pricing,inventory,notification,mockapi}/
internal/platform/{config,postgres,kafka,rabbitmq,redis,observability}/
internal/domain/                 # only shared, stable domain types if duplication emerges
db/migrations/                   # versioned PostgreSQL schema migrations
deployments/{docker,kubernetes}/ # local compose and manifests, added in later tasks
chaos/                           # local Litmus experiment definitions, later task
docs/
scripts/                         # reproducible local helpers, later task
```

The existing `cmd/` and `internal/` service directories are sensible. Prefer service-owned implementation packages under `internal` over a generic `pkg` API: no stable external library is currently required. Avoid an all-purpose `internal/shared` package; introduce only narrow platform helpers after concrete duplication appears. `cmd/load-generator` and `cmd/reconciliation-checker` are currently empty planned directories and are not part of the five required services; decide their scope in a later exercise. Put migrations in a dedicated root `db/migrations` rather than scattering SQL under each service while all services share one database. Keep Docker/Kubernetes, chaos, and scripts empty until their implementation phases.

## Library recommendations (proposed; add none in this task)

| Concern | Recommendation | Alternatives and trade-off |
|---|---|---|
| PostgreSQL | `github.com/jackc/pgx/v5` and `pgxpool` | Strong PostgreSQL support, context-aware APIs and pooling; `database/sql` driver offers a standard abstraction but hides PostgreSQL-specific capabilities. Use explicit SQL first; consider `sqlc` only if query volume/type safety warrants generated code. |
| Kafka | `github.com/twmb/franz-go/pkg/kgo` v1.22.4 (selected for Task 1.1.2) | Go-native client with synchronous producer results, explicit acknowledgement and manual offset controls; Sarama is familiar but has different API/maintenance trade-offs. Validate the actual broker version before deployment. |
| RabbitMQ | `github.com/rabbitmq/amqp091-go` | Official AMQP 0-9-1 client with confirms/acks; lower-level lifecycle and reconnect handling must be implemented deliberately. |
| Redis | `github.com/redis/go-redis/v9` | Common client with context and pooling; keep Redis optional and avoid coupling domain logic to its types. |
| SMTP | `github.com/wneessen/go-mail` for a fuller client, or `net/smtp` for minimal dependency | `net/smtp` is standard but low-level and limited; either remains a local Mailpit SMTP adapter. Verify maintained library API/security posture when implementation begins. |
| HTTP routing | `net/http` initially; `github.com/go-chi/chi/v5` if middleware/routing needs grow | Standard library minimizes dependencies and supports robust servers; chi adds composable routing without a large framework. |
| Circuit breaker | `github.com/sony/gobreaker` if needed after bounded timeouts/retries | Small focused API; a breaker can hide failures if thresholds are poorly chosen. Keep retries, breaker and concurrency budgets coordinated. |
| Logging | `log/slog` | Standard structured logging, no dependency. Add a handler only for a demonstrated output/collection need. |
| Metrics | `github.com/prometheus/client_golang` | Native Prometheus model; control label cardinality and expose only bounded dimensions. OpenTelemetry can be added later if distributed tracing is required. |

Pin dependencies during implementation after checking compatibility and support. The Task 1.1.2 implementation pins franz-go v1.22.4; other future recommendations remain unpinned until their implementation begins.

## Unresolved decisions

1. Authentication, customer identity, and how rate-limit buckets are derived.
2. Whether inventory reservations expire or are permanent once confirmed; the initial staged flow avoids pre-pricing reservations.
3. Retry budgets, stuck-order thresholds, outbox retention, DLQ retention/redrive authority, and admission thresholds; set from explicit exercise objectives and observed local capacity.
4. Broker versions, Kafka partition count/replication, RabbitMQ quorum/classic queue choice, and local resource budget.
5. Whether service-specific PostgreSQL roles/schemas and later database separation are in scope for the first implementation.
6. Pricing quote validity, currency/rounding rules, and external API idempotency semantics.
7. SMTP duplicate tolerance and notification content/privacy requirements.
8. Migration tool, schema compatibility policy, and whether tracing is needed alongside metrics/logs.
