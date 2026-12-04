# OrderFlow engineering decisions (proposed)

**Status:** This document distinguishes **accepted** design invariants, **proposed** implementation choices, and **unresolved** configuration/domain choices. The Task 1.1.1 order API and Task 1.1.2 Kafka infrastructure have source code and unit tests in the repository; local PostgreSQL/Kafka runtime behavior is not claimed here. See [architecture.md](architecture.md) and [kafka-infrastructure.md](kafka-infrastructure.md) for contracts and recovery details.

## Accepted direction for implementation

The following are accepted correctness constraints: PostgreSQL is authoritative for accepted orders and idempotency; order and outbox writes are atomic; delivery is at least once; a received/claimed message is not completed until its business result, inbox terminal state, and outgoing events commit together; external calls are never made inside an open database transaction; and SMTP delivery is not exactly once.

### PostgreSQL is authoritative; accept only after commit

An order is accepted only after its order, lines, idempotency record, and `order.created` outbox row commit together. This avoids acknowledging work that exists only in process memory or in Redis. A synchronous database write is appropriate at the HTTP boundary because it is the durable acceptance point; making that query run in a goroutine would not make the operation safer or faster. Every query uses request/worker contexts and bounded pool capacity.

### Transactional outbox with at-least-once publication

Direct dual writes to PostgreSQL and Kafka/RabbitMQ can lose or orphan work. Each database state transition and its outbox row therefore share one transaction. A relay claims bounded batches, publishes, waits for acknowledgement, and marks sent. A crash at the acknowledgement/mark boundary can duplicate a message; consumer inbox records and idempotent transitions handle it. Exactly-once external effects are not promised.

### Durable inbox, processing claims, and leases

`processed_messages` is a stateful inbox, not a boolean “seen” set. Its unique `(consumer_name, message_id)` prevents competing claims. `PROCESSING` and `RETRY_PENDING` are recoverable and must never be mistaken for completion. A lease with owner token, expiry, attempts, and next-attempt time permits recovery after termination; conditional ownership checks fence stale workers. The business result, inbox `COMPLETED`/terminal `FAILED`, and resulting outbox events share one transaction. Kafka offsets and RabbitMQ acknowledgements follow that durable commit, or follow durable transfer to a retry scheduler/outbox. A recovery scanner reclaims expired leases and due retries.

For pricing, call the external API outside any database transaction and reuse a stable key for the logical pricing attempt. If the dependency honors idempotency, a retry after an uncertain timeout/crash resolves to the same external operation. If it does not, duplicate calls remain possible; the initial mock API should be deterministic and side-effect-free. The PostgreSQL transaction that wins the lease stores the quote, updates order/version, completes inbox, and writes lifecycle outbox atomically. A crash after that commit but before Kafka offset commit is harmless redelivery; an incomplete inbox row is never acknowledged as done.

### Durable notification state and honest SMTP semantics

Notification state is `PENDING → PROCESSING → SENT`, with `PROCESSING → RETRY_PENDING → PROCESSING` for transient errors/expired leases, and `PROCESSING/RETRY_PENDING → FAILED` for permanent or exhausted work. A stable ID is created and persisted before Rabbit publication. Each attempt has durable start/outcome information; leases allow abandoned processing to be reclaimed. SMTP calls occur outside DB transactions. Rabbit delivery is acknowledged only after durable terminal state or after `RETRY_PENDING` and responsibility transfer to the durable retry outbox/scheduler. Existing `PROCESSING` state is not a dedupe success. If SMTP accepted the email but the success transaction did not commit, retry may duplicate the email; no universal SMTP idempotency mechanism can close that transaction gap. If success committed before Rabbit ack, redelivery observes `SENT` and skips SMTP.

For permanent/exhausted failure, one PostgreSQL transaction changes the notification to `FAILED`, records the final attempt, and inserts a stable `notification_dlq_outbox` row. This DB state does **not** prove that RabbitMQ has a DLQ message. A separate relay publishes a persistent message to the durable DLQ route using publisher confirms and mandatory routing checks; only a positive confirm with no unroutable return marks the outbox published. The original Rabbit delivery is acknowledged only after that publication state is durable. If the process crashes before DLQ publish, the outbox relay retries and source redelivery remains deferred/unacked. If it crashes after Rabbit accepts the DLQ message but before the outbox update, retry may publish a duplicate; stable DLQ message ID makes it recognizable. If it crashes after marking published but before acknowledging the source delivery, redelivery sees `FAILED` plus published outbox and acknowledges without another SMTP attempt. Reconciliation detects FAILED rows without failure outbox rows and stale/unpublished DLQ outbox rows. Exactly-once DLQ delivery is not claimed.

### Order workflow and retry semantics

Accepted transitions are `PENDING→PRICING→PRICED→INVENTORY_RESERVED→CONFIRMED`, with business failures from `PRICING` or `PRICED` to `FAILED`; reservation and confirmation normally commit together. `FAILED→PENDING` requires an audited operator retry with a new attempt ID, aggregate version, and correlation lineage. Transient infrastructure faults preserve the business state while separate work records become `RETRY_PENDING`/`PROCESSING`. Inventory waits for pricing completion to avoid reserving stock for an unpriceable order and to make the quoted amount available for the reservation/confirmation decision.

### Choreographed staged order workflow

Pricing consumes order creation; inventory consumes successful pricing. Reservation is all-or-nothing and confirmation occurs only after stock commits. This avoids independent workers racing to declare a final outcome and avoids holding inventory while a quote is unavailable. Terminal failures remain visible with stable reason codes. Retryable infrastructure errors retain durable state until bounded retry policy resolves them. A future operator-driven retry policy must create a new attempt/correlation lineage rather than mutate history invisibly.

### PostgreSQL reservation under transaction

Use conditional updates and a reservation ledger with unique order identity. Never rely on read-then-write stock checks in Go, Redis locks, or in-memory state. Update all lines in one short transaction in deterministic SKU order; rollback on any unavailable line. Keep external network operations outside locks and transactions.

### Redis is optional

Use cache-aside with TTL for tolerably stale reference/pricing data. Persist API idempotency in PostgreSQL; Redis accelerates lookup only. Rate limiting uses atomic Redis operations when available, but route policy must decide whether a Redis outage invokes conservative local throttling or rejects traffic. No business invariant depends on Redis availability.

**Proposed local fallback:** cache read errors act as misses; write errors do not discard a fetched value. PostgreSQL remains the idempotency authority. During Redis outage, apply conservative in-process limits per API replica and emit degraded-mode telemetry; document that aggregate traffic can exceed the nominal limit because replica-local counters are neither shared nor restart-persistent. Bound request sizes and in-flight expensive work regardless. A strict global limit would require a healthy shared limiter or fail-closed behavior.

### Kafka for lifecycle; RabbitMQ for notification work

Kafka gives replayable, keyed lifecycle history, with order ID as key for per-order ordering. RabbitMQ provides work-queue acknowledgements and redelivery for SMTP jobs. Durable queues/messages and publisher confirms improve persistence but do not replace consumer idempotency or HA topology. Notification outbox rows bridge the PostgreSQL-to-RabbitMQ boundary.

**Accepted for Task 1.1.2:** use `github.com/twmb/franz-go/pkg/kgo` at v1.22.4, compatible with the repository's Go 1.27.4 toolchain. It provides synchronous producer results, explicit acknowledgements, manual consumer offset commits, and direct control of polling. The producer waits for all in-sync replicas; the local broker topology still determines what that acknowledgement means. Consumer polling is limited to one record until ordered batch-offset handling exists. See [kafka-infrastructure.md](kafka-infrastructure.md) for the current implementation boundary.

### Bounded failure handling

Use timeouts, bounded retries with capped exponential backoff and jitter, concurrency limits, and circuit breaking for external dependencies. Retry only errors classified as transient and make attempt budgets observable. Infinite retries, unbounded goroutines, and unbounded broker prefetch are rejected because they amplify outages. Dead-letter queues and outbox backlog alarms make exhausted work inspectable.

### Locality and honest availability claims

All deployments, mail delivery, and chaos exercises stay local. Mailpit is the sole SMTP target. Docker Desktop Kubernetes supports realistic container/process experiments but shares the host and often uses singleton stateful dependencies. Multiple API/worker replicas demonstrate horizontal process scaling; they do not prove database, broker, storage, or zone redundancy. HA claims require explicit redundant topology and failure evidence.

### Service-oriented Go layout without premature public packages

Keep binaries in `cmd`, service-specific behavior in `internal`, schema history in `db/migrations`, and operational assets under existing `deployments`, `chaos`, and `scripts` roots as later phases populate them. Do not create a broad shared package solely to avoid a small amount of duplication. Shared platform adapters can be added when their boundaries are concrete. No `pkg` public API is currently justified.

## Alternatives considered

| Decision | Alternative | Reason not selected initially |
|---|---|---|
| SQL outbox relay | Publish to Kafka before committing the order | Kafka success plus DB rollback creates an event for a nonexistent order; DB success plus Kafka failure loses notification of the order. |
| Outbox relay | Distributed transaction across PostgreSQL and broker | Adds operational complexity and does not cover SMTP; at-least-once plus idempotent consumers is more inspectable for fault exercises. |
| Order workflow | Reserve inventory concurrently with pricing | Can reserve stock for unpriceable orders and adds compensation/release complexity. May be reconsidered if latency objectives demand it. |
| Inventory invariant | Redis lock or application read-modify-write | Does not provide durable atomicity with the stock record and is unsafe under process/network failure. |
| Redis idempotency | Redis-only key | Eviction/restart can admit duplicate orders; PostgreSQL must enforce uniqueness at the acceptance boundary. |
| Notification handoff | Inventory worker publishes directly to RabbitMQ after DB commit | Crash between commit and publish loses email work; publish before commit can send for rolled-back state. Notification outbox removes that gap. |
| Notification guarantee | Exactly-once email | SMTP acceptance and local DB commit cannot share a transaction; uncertain outcomes can duplicate. State this explicitly and make notification IDs stable. |
| DLQ handoff | Treat PostgreSQL `FAILED` as proof the Rabbit DLQ contains the message | DB state and broker publication are separate systems. Use a failure outbox, publisher confirmation plus routing check, source ack only after confirmation, and reconciliation; duplicates remain possible. |
| Consumer dedupe | Treat any inbox row as completed | A crash can leave a claimed but unfinished operation; only a terminal inbox/business/outbox transaction permits offset commit or ack. |
| Notification acknowledgement | Ack on receipt or after writing `PROCESSING` | Rabbit redelivery would be suppressed while SMTP was never completed. Ack follows terminal state or durable retry handoff. |
| HTTP framework | Large full-stack web framework | Initial routes and middleware fit `net/http` or chi; extra framework behavior is not yet justified. |
| Database access | ORM | Explicit SQL better exposes transaction boundaries, guarded inventory updates, and query counts. Revisit only with concrete productivity evidence. |

## Operational policies to decide before relevant implementation

- Define request, SQL, broker, SMTP, and mock API deadlines from a local latency budget; propagate contexts through every call.
- Size pools and worker concurrency from a documented resource budget across replicas. A per-pod limit multiplied by HPA replicas must remain under database/broker limits.
- Specify retryable error classes, maximum attempts/age, jitter, dead-letter retention, manual redrive controls, and poison-message alerting.
- Cap request body size, order lines, outbox batch sizes, broker prefetch, and in-flight external requests.
- Monitor outbox age/depth, consumer lag, retry counts, DLQ depth, DB pool wait, reservation conflicts, notification age, and dependency breaker state.
- Apply retention/privacy rules to idempotency payloads, processed-message records, notification recipients, and event data before production-like datasets are used.

## Proposed vs unresolved

**Accepted:** PostgreSQL transactional order/outbox write; Task 1.1.2 outbox claim token/expiry and conditional publish marking; Kafka at-least-once publication with stable event IDs and aggregate key; consumer inbox uniqueness/hash and receive-before-offset-commit; durable processing lease primitives. These do not implement pricing/inventory business handlers or a runtime recovery scanner.

**Proposed:** future recovery scanner deployment and retention policy; deterministic mock pricing API; stable pricing/notification IDs; database-backed notification retry schedule; a `notification_dlq_outbox` committed with `FAILED`, relayed with RabbitMQ publisher confirmation and routing checks before acknowledging the original source delivery; reconciliation for pending/discrepant DLQ rows; per-process rate-limit fallback during local Redis outage.

**Unresolved:** lease duration/renewal cadence; external API idempotency support and key retention; retry attempt/age budgets; exact operator retry authorization and quote reuse validity; DLQ retention, alert thresholds and redrive authorization; SMTP provider idempotency support (Mailpit is only a test sink); rate-limit values and whether any route must fail closed during Redis outage. These are configuration/product decisions, not guarantees implied by this design.
