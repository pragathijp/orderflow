# OrderFlow implementation roadmap (proposed)

**Scope:** local Windows/PowerShell development with Docker Desktop Kubernetes. All deployments and LitmusChaos experiments stay on the local cluster. Mailpit is the only SMTP target. This roadmap preserves the mentor's four main phases and exercise numbering. It is a plan, not evidence of implementation or runtime validation.

## Preliminary design task — Architecture preparation

Review and resolve the accepted/proposed/unresolved decisions in [architecture.md](architecture.md) and [engineering-decisions.md](engineering-decisions.md). Confirm event schemas, order transitions, durable inbox/lease semantics, notification retry ownership, local resource limits, and safety guardrails before implementation. This preparation is outside the mentor's four implementation phases.

Acceptance criteria: reviewers agree on the correctness invariants; unresolved configuration choices have owners/decision points; no external or shared cluster is selected.

## Phase 1 — Build the Happy Path

### Exercise 1.1: Core services

Tasks:

1. Implement the five required Go services: `order-api`, `pricing-worker`, `inventory-worker`, `notification-service`, and `mock-external-api`.
2. Add PostgreSQL migrations and durable order acceptance with a transactional Kafka outbox; return accepted only after commit. **Task 1.1.1 is present; Task 1.1.2 now provides the outbox relay, Kafka contract/producer and durable inbox primitives.**
3. Implement Kafka event envelopes and durable consumer inbox state. The Task 1.1.2 adapter persists receipt before offset commit and provides lease/transaction primitives; future workers must atomically commit business results, inbox terminal state, and outbox events and must not hold database transactions across HTTP calls.
4. Implement pricing call to the local mock API, then inventory reservation after pricing completion; use conditional all-or-nothing stock updates.
5. Implement stable notification IDs, notification records/outbox, RabbitMQ publisher confirms, and Mailpit delivery.

Dependencies: preliminary architecture decisions and local configuration conventions.

Acceptance criteria: a local order can progress from accepted through priced, reserved, confirmed, and notification submitted; status is queryable; event and database transitions are durable; an incomplete inbox record does not suppress recovery; no real email is sent.

### Exercise 1.2: Containerization and Kubernetes deployment

Tasks:

1. Containerize services and local dependencies; create Kubernetes resources for Docker Desktop only.
2. Add ConfigMaps/Secrets, resource requests/limits, readiness/liveness/startup probes, graceful shutdown, and bounded replicas.
3. Document local cluster context/namespace checks, startup/readiness, data persistence, and cleanup.

Dependencies: Exercise 1.1 service interfaces and health endpoints.

Acceptance criteria: the happy path runs in the local Docker Desktop cluster; no manifest targets a shared/development/AKS/production cluster; pod termination allows durable work to recover; single-instance stateful dependencies are explicitly documented as non-HA.

### Exercise 1.3: Observability

Tasks:

1. Add structured logs, health endpoints, Prometheus metrics, and local scrape configuration.
2. Expose bounded-cardinality signals for order states, processing leases/expiry, outbox age, Kafka lag, Rabbit backlog/DLQ, SMTP attempts, database pool pressure, and dependency outcomes.
3. Add dashboards or documented queries and correlation IDs across API, events, workers, and notification attempts.

Dependencies: Exercises 1.1 and 1.2.

Acceptance criteria: operators can identify stuck processing, expired leases, retry growth, and dependency unavailability using local telemetry; secrets and sensitive payloads are not logged.

## Phase 2 — Make It Resilient

Every exercise retains the mentor's title and number. Each builds on the Phase 1 happy path; all fault injection remains local.

### Exercise 2.1 — Timeouts

**Purpose:** Bound how long API, database, broker, mock API, Redis, and SMTP operations can occupy resources.

**Implementation tasks:** Set request/statement/client deadlines; propagate Go contexts; ensure external HTTP/SMTP calls occur outside PostgreSQL transactions; define timeout error classification and metrics.

**Failure scenarios to test:** PostgreSQL stalls; Kafka/RabbitMQ stops responding; mock API and Mailpit delay beyond deadlines; client disconnects during order submission.

**Acceptance criteria:** Every operation has a finite deadline; a timeout never reports an uncommitted order accepted; consumer work remains recoverable and unacked/uncommitted or durably scheduled; concurrency stays bounded.

### Exercise 2.2 — Retries with exponential backoff and jitter

**Purpose:** Recover transient failures without synchronized retry storms or unlimited work.

**Implementation tasks:** Define retryable/permanent classes, capped exponential delays with jitter, max attempts/age, durable `RETRY_PENDING` state, next-attempt scheduling, and telemetry for pricing, broker, DB, and notification work.

**Failure scenarios to test:** Intermittent PostgreSQL/broker errors; mock API 5xx/timeouts; SMTP temporary failures; pod termination during a retry delay; retry budget exhaustion.

**Acceptance criteria:** Retries are bounded and durable across restart; permanent errors do not loop; exhausted work reaches the specified terminal failure/DLQ workflow; retries do not change order business state until a legal outcome commits.

### Exercise 2.3 — Circuit breaker

**Purpose:** Stop repeated calls to a dependency that is persistently failing and allow controlled recovery probes.

**Implementation tasks:** Add a breaker around mock-external-api calls; define closed/open/half-open policy, thresholds, reset window, and metrics; coordinate breaker behavior with timeout and retry budgets.

**Failure scenarios to test:** Sustained mock API failure, slow responses, recovery after open interval, and worker replicas observing failure concurrently.

**Acceptance criteria:** Open state bounds downstream calls; half-open probes are bounded; breaker rejection is treated as retryable durable pricing work rather than a completed inbox message; recovery resumes pricing without losing events.

### Exercise 2.4 — Idempotency

**Purpose:** Prevent duplicate accepted orders and duplicate committed business effects under retries and redelivery.

**Implementation tasks:** Enforce API idempotency in PostgreSQL; implement durable inbox claims/leases and terminal states; use stable pricing API and notification IDs; guard order transitions with aggregate versions; document SMTP's unavoidable duplicate boundary.

**Failure scenarios to test:** Repeated API key with same/different payload; duplicate/stale Kafka events; pricing crashes before/during/after external call and around DB/offset commit; notification redelivery after SENT; SMTP accepted before success commit.

**Acceptance criteria:** One key/payload maps to one accepted order; DB result, inbox completion, and outgoing events are atomic; incomplete `PROCESSING` does not suppress recovery; supported external idempotency keys are reused; duplicate email is disclosed as possible only at the SMTP/DB uncertainty boundary.

### Exercise 2.5 — Transactional outbox

**Purpose:** Reliably bridge PostgreSQL state changes to Kafka and RabbitMQ without distributed transactions.

**Implementation tasks:** Implement bounded outbox relays with claim/recovery, Kafka/Rabbit publisher confirmations, stable event/job IDs, retry metadata, and backlog monitoring. Include lifecycle, notification, retry-scheduler, and notification-DLQ failure outboxes where required.

**Failure scenarios to test:** Broker unavailable; relay killed before publish, after publish before confirm, and after confirm before marking the row delivered; unroutable Rabbit publish; duplicate publish.

**Acceptance criteria:** Committed business state always has durable corresponding outbox intent; an outbox row is marked delivered only after broker confirmation and successful routing where required; uncertain outcomes may duplicate but cannot silently lose work; consumers are idempotent.

### Exercise 2.6 — Dead-letter queues

**Purpose:** Quarantine poison/exhausted work while preserving a recoverable audit trail.

**Implementation tasks:** Define durable DLQ topology, stable failure IDs, bounded redrive, and monitoring. For notifications, atomically set PostgreSQL state `FAILED` and create `notification_dlq_outbox`; a publisher sends persistent DLQ messages with publisher confirms and mandatory-return handling. Mark the outbox delivered only after confirmed, routable publication. Ack the original Rabbit delivery only after durable terminal state and DLQ publication confirmation are observable. Add reconciliation for `FAILED` rows lacking a published DLQ outbox and stale pending outbox rows.

**Failure scenarios to test:** malformed/exhausted notification; DLQ unavailable/unroutable; process crash after FAILED/outbox commit but before DLQ publish; crash after DLQ broker acceptance before outbox mark; crash after mark before original delivery ack; duplicate DLQ publication.

**Acceptance criteria:** PostgreSQL `FAILED` alone is never treated as proof that a DLQ message exists; the original delivery is not acknowledged before the DLQ handoff is confirmed; recovery republishes pending outbox rows; duplicate DLQ messages are recognizable by stable ID; delivery remains at least once, not exactly once.

### Exercise 2.7 — Graceful degradation

**Purpose:** Preserve core order correctness when optional or downstream dependencies are unavailable.

**Implementation tasks:** Make Redis optional (cache miss on read failure, skip failed cache writes, PostgreSQL idempotency authoritative); define per-process rate-limit fallback and telemetry; retain Kafka/Rabbit work in outboxes; keep confirmed order state independent of email delivery; define backlog-based admission behavior.

**Failure scenarios to test:** Redis loss during cache and idempotency lookups; Kafka outage with growing outbox; Rabbit outage; SMTP outage; degraded dependency combinations.

**Acceptance criteria:** No order correctness invariant depends on Redis; cache outage does not block valid DB-backed work; rate-limit degradation does not claim a strict global limit; accepted orders and notification intent remain durable within configured backlog bounds.

### Exercise 2.8 — Graceful shutdown

**Purpose:** Stop service replicas without losing in-flight durable work.

**Implementation tasks:** Stop intake, bound drain time, cancel contexts on deadline, release/expire claims safely, close clients, and order Kafka offset/Rabbit ack behavior after durable state.

**Failure scenarios to test:** Terminate order-api, pricing-worker, inventory-worker, and notification-service before and after DB commits, external calls, and broker acknowledgements.

**Acceptance criteria:** Uncommitted transactions roll back; committed work is replay-safe; expired leases recover; no incomplete inbox is acknowledged as complete; shutdown completes within configured limits.

### Exercise 2.9 — Backpressure and rate limiting

**Purpose:** Prevent overload from creating unbounded goroutines, queues, database connections, or dependency calls.

**Implementation tasks:** Bound HTTP body/line counts, worker concurrency, DB pools, broker prefetch, outbox batches, retry queues, and external calls; configure Redis token bucket/window and conservative local fallback; expose queue/pool saturation and admission metrics.

**Failure scenarios to test:** Concurrent order bursts, slow database, stalled workers, broker backlog growth, Redis outage across multiple API replicas, and expensive endpoint abuse.

**Acceptance criteria:** Resource use stays within configured bounds; overload is rejected/deferred predictably; per-replica fallback is explicitly best-effort and aggregate overshoot is measured/documented; no accepted order is lost due solely to throttling after commit.

Dependencies: Phase 1 happy path and telemetry. Exercise topics and numbering above are fixed.

## Phase 3 — Break It with Chaos

All experiments run only against the explicitly verified local Docker Desktop Kubernetes context and namespace. Each experiment records hypothesis, scope, limits, steady-state baseline, expected invariant, stop/rollback, recovery evidence, and observed result. Do not run against shared or production clusters.

### Experiment 3.1 — PostgreSQL failure

**Scope:** Interrupt or deny PostgreSQL access for `order-api`, pricing-worker, inventory-worker, notification-service, and outbox/recovery processes.

**Recovery scenarios:** Fail order acceptance; interrupt pricing result, all-or-nothing inventory transaction, notification attempt/FAILED-outbox commit, and reconciliation reads.

**Success evidence:** No uncommitted order is reported accepted; inventory does not partially decrement; consumers do not acknowledge uncommitted work; services recover after DB returns and reconciliation finds no missing committed work.

### Experiment 3.2 — Kafka failure

**Scope:** Stop or isolate Kafka from order-api outbox relay and pricing/inventory consumers.

**Recovery scenarios:** Accumulate lifecycle outbox rows; restart relay after uncertain publication; retain consumer offsets/leases through outage; restore broker and replay duplicates.

**Success evidence:** PostgreSQL remains authoritative; backlog/admission policy is observable; no event is silently lost; duplicate publication does not repeat committed business effects.

### Experiment 3.3 — RabbitMQ failure

**Scope:** Stop or isolate RabbitMQ from notification outbox, retry scheduler, and notification-service.

**Recovery scenarios:** Accumulate notification jobs and retry/DLQ outboxes; restore broker; force confirm uncertainty and duplicate publication.

**Success evidence:** Notification intent remains durable; relays retry; order confirmation is unaffected; no notification or DLQ outbox is silently marked delivered without confirmation/routing.

### Experiment 3.4 — Redis failure

**Scope:** Stop/restart Redis or block access from API replicas.

**Recovery scenarios:** Cache read/write failure, repeated API idempotency key during outage, rate limiting across replicas, and cache recovery.

**Success evidence:** Cache misses/writes degrade safely; PostgreSQL prevents duplicate accepted orders; per-process rate limiting reports degraded mode and is not presented as a strict global cap.

### Experiment 3.5 — External API failure

**Scope:** Apply latency, packet loss, timeouts, and errors to mock-external-api as seen by pricing-worker replicas.

**Recovery scenarios:** Breaker opens/half-opens; kill pricing-worker before/during call, after response before commit, and after commit before offset commit; retry with stable key.

**Success evidence:** Calls and retries stay bounded; leases recover; no incomplete inbox is skipped; order reaches PRICED or explicit FAILED after policy exhaustion; duplicate external operation risk is recorded if key support is absent.

### Experiment 3.6 — SMTP failure

**Scope:** Stop Mailpit or block SMTP from notification-service.

**Recovery scenarios:** Fail before/during SMTP, terminate after SMTP accepts before success commit, and terminate after SENT commit before Rabbit acknowledgement; exercise retry and failure-outbox/DLQ flow.

**Success evidence:** `SENT` is never recorded without the success transaction; SMTP uncertainty may cause a duplicate but is visible; exhausted jobs become PostgreSQL FAILED plus a recoverable DLQ outbox and are not falsely acknowledged before confirmed DLQ publication.

### Experiment 3.7 — Own-service failures: pod deletion, CPU, memory and network

**Scope:** Within safe local limits, inject pod deletion, CPU pressure, memory pressure, and network disruption against each of the five Go services and their broker/DB connections.

**Recovery scenarios:** Exercise probes, replica replacement, bounded shutdown, lease expiry, Kafka redelivery, Rabbit redelivery, outbox relay recovery, and no-progress detection.

**Success evidence:** Stateless service replicas recover; processing is bounded and replay-safe; stateful dependencies' single points of failure remain explicitly documented; the experiment does not overstate HA.

### Experiment 3.8 — Combined chaos game day

**Scope:** Combine at least two controlled failures at once (for example, mock API latency plus pricing-worker deletion, or RabbitMQ outage plus notification pod deletion; a later round may include Redis loss with bounded API load). Define limits and rollback before starting.

**Recovery scenarios:** Maintain a concurrent stream of uniquely identified orders; inject the selected failures, restore dependencies in a recorded sequence, and run order/outbox/inbox/notification reconciliation after recovery.

**Success evidence:** Verify overall correctness across the system: no lost accepted order, no oversell, legal order transitions only, durable retry/DLQ state, no incomplete inbox suppressed, bounded retries/resources, and eventual recovery or explicit terminal failure. Record SMTP duplicate ambiguity where the failure timing permits it. All components and fault targets remain in the local Docker Desktop cluster.

Dependencies: Phase 2 resilience behavior, local manifests, metrics, and fail-closed cluster guardrails.

Acceptance criteria: each experiment has recorded evidence for no lost accepted order, no oversell, bounded resource use, safe recovery or visible terminal failure, and local-only execution. Do not claim HA from pod deletion experiments alone.

## Phase 4 — Load and Correctness Verification

### Exercise 4.1: Go load generator

Build a bounded, configurable Go load generator for local API scenarios. Include rate/concurrency/duration limits, deterministic input, idempotency-key modes, graceful stop, and summary output. Record machine, cluster resources, workload parameters, and raw observations; do not invent benchmarks.

### Exercise 4.2: Go reconciliation checker

Build a read-only checker that compares accepted orders, legal lifecycle transitions, inventory reservations/stock, outbox publication, consumer terminal state, and notification state. Report discrepancies with stable identifiers; it must not silently repair state. Any future repair command requires an explicit audited design.

Dependencies: Phase 1 end-to-end flow and Phase 2 correctness invariants; Phase 3 experiments provide recovery scenarios for verification.

Acceptance criteria: repeated/concurrent loads preserve idempotency and no-oversell invariants; the checker detects seeded inconsistencies and confirms recovered runs; throughput/latency claims include reproducible workload and environment details.
