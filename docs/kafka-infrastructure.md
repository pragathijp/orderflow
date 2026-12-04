# Kafka event infrastructure — Task 1.1.2

This document describes the implemented infrastructure boundary. It does not claim that Kafka, PostgreSQL or the relay has been run in this environment. Pricing and inventory business handlers remain future work. At-least-once publication is supported; exactly-once delivery is not promised.

## Event contract

The JSON envelope preserves the fields already written by `order-api`: `id`, `type`, `schema_version`, `occurred_at`, `correlation_id`, `causation_id`, `aggregate`, and `data`. UUID fields use canonical UUID syntax; timestamps use Go's RFC3339Nano JSON representation; aggregate version and schema version are positive, and the supported envelope schema version is currently 1. Unknown envelope fields are tolerated by JSON decoding. `order.created` data is validated for matching order/aggregate IDs, a three-letter uppercase currency, 1–100 bounded SKU lines, and positive quantities. Other event types must carry an object payload and are validated by their future owning contract.

```json
{
  "id": "163fc09c-a65d-4eeb-a333-6835bc00abcb",
  "type": "order.created",
  "schema_version": 1,
  "occurred_at": "2026-01-02T03:04:05Z",
  "correlation_id": "4328cd35-caa2-4bc1-8b57-065e4c75c9d8",
  "causation_id": null,
  "aggregate": {
    "type": "order",
    "id": "3d598f9f-4f7c-42bd-8e69-25302e21f430",
    "version": 1
  },
  "data": {
    "order_id": "3d598f9f-4f7c-42bd-8e69-25302e21f430",
    "currency": "USD",
    "items": [{"sku": "SKU-RED-1", "quantity": 2}]
  }
}
```

The relay publishes to the configured topic with the aggregate ID as key. PostgreSQL selects only the earliest unpublished event for an aggregate at a time, preserving per-order order even with concurrent relays. Partition count changes can affect key-to-partition mapping and require an explicit ordering review.

## Outbox relay lifecycle

1. In a short PostgreSQL transaction, the relay selects eligible unpublished rows using `FOR UPDATE SKIP LOCKED`, sets a claim token and expiration, and increments the attempt count. An unexpired claim is not eligible.
2. The transaction commits before Kafka I/O. The bounded relay publishes synchronously with all-in-sync-replica acknowledgement and a stable aggregate key.
3. Only after Kafka returns success does a conditional update mark the row published and clear its lease. The update requires the same token and an unexpired lease; stale workers cannot acknowledge a reclaimed row.
4. A publish error conditionally clears the lease and stores a bounded error string. A crash without release is recovered when the lease expires. Polling retries are fixed-interval at this task's scope; retry backoff/jitter belongs to Phase 2.

Kafka may accept an event while the response is lost, or the relay may terminate after broker acknowledgement but before PostgreSQL marks it published. In either case a later lease owner may publish the stable event ID again. This is expected at-least-once behavior. Consumers use the `(consumer_name, message_id)` key and payload hash to detect identical duplicates and reject event-ID reuse with different bytes.

## Consumer inbox boundary

The reusable Kafka consumer disables automatic offset commits and polls one record at a time. It validates the envelope and requires the Kafka key to equal the aggregate ID. It inserts a durable `RECEIVED` inbox row (or confirms an identical existing row) in a committed PostgreSQL transaction before synchronously committing that Kafka record's offset. A conflicting payload hash prevents offset commit. If PostgreSQL fails, the record is not committed. If the offset commit response is uncertain, redelivery finds the durable inbox row.

`processed_messages` tracks `RECEIVED`, `PROCESSING`, `RETRY_PENDING`, `COMPLETED`, and `FAILED`. `Claim` uses a short transaction, `SKIP LOCKED`, a token and lease to claim new/due work or reclaim expired processing. `Complete` invokes a database-only callback and marks the inbox complete in the same transaction; future business handlers must write their business result and outgoing outbox records through that callback. `Retry` and `Fail` are conditional on current unexpired ownership. No PostgreSQL transaction may span an external HTTP request. This task provides the durable queue/claim/transaction primitives, not a pricing or inventory worker loop.

Because this consumer first durably transfers ownership to PostgreSQL, its Kafka offset can advance while work is still `RECEIVED`/`PROCESSING`: the database recovery scanner is then the owner. Production workers must run a bounded scanner over the inbox and alert on overdue work; they must not treat inbox existence as completion. Inbox retention must exceed the supported broker replay horizon.

## Configuration and local use

`cmd/order-api` remains Kafka-independent. Run the relay separately after applying migrations:

```powershell
$env:ORDERFLOW_DATABASE_URL = "postgres://orderflow:local-only@127.0.0.1:5432/orderflow?sslmode=disable"
$env:ORDERFLOW_KAFKA_BROKERS = "127.0.0.1:9092"
$env:ORDERFLOW_KAFKA_TOPIC = "order.lifecycle.v1"
go run ./cmd/outbox-relay
```

| Variable | Default | Validation / use |
|---|---|---|
| `ORDERFLOW_KAFKA_BROKERS` | `127.0.0.1:9092` | Comma-separated nonempty addresses. |
| `ORDERFLOW_KAFKA_TOPIC` | `order.lifecycle.v1` | Nonempty target topic. |
| `ORDERFLOW_KAFKA_CONSUMER_GROUP` | `orderflow-inbox-v1` | Nonempty group for reusable consumer. |
| `ORDERFLOW_RELAY_BATCH_SIZE` | `50` | Integer 1–1000. |
| `ORDERFLOW_RELAY_POLL_INTERVAL` | `1s` | Positive duration. |
| `ORDERFLOW_KAFKA_PUBLISH_TIMEOUT` | `5s` | Positive delivery deadline. |
| `ORDERFLOW_OUTBOX_CLAIM_LEASE` | `5m` | Must cover serial batch size × publish timeout. |
| `ORDERFLOW_KAFKA_CONSUMER_POLL_RECORDS` | `1` | Currently required to stay at 1, preventing a failed earlier offset from being bypassed by committing a later record. |

Migrations remain an explicit operator action; neither binary migrates on startup. Do not place credentials in broker addresses or log them. TLS/SASL configuration is unresolved because this task targets local unauthenticated Kafka only.

Run unit tests and vet with `go test ./...` and `go vet ./...`. PostgreSQL integration tests use the existing loopback-only `ORDERFLOW_TEST_DATABASE_URL` guard and create an isolated schema. A Kafka producer smoke test may be enabled with `ORDERFLOW_KAFKA_TEST_BROKERS` and `ORDERFLOW_KAFKA_TEST_TOPIC`; it requires a pre-created local test topic. No production broker is used.

## Scope and limitations

- PostgreSQL remains authoritative; the initial `order.created` write stays in the API's existing order transaction.
- Publication is at least once; a duplicate can cross broker acknowledgement and database marking.
- The first producer is synchronous and sequential, with bounded buffers and claim batches. Metrics, backoff/jitter, circuit breaking, and backlog admission control remain later resilience/observability work.
- Consumer infrastructure persists the Kafka record before offset commit and exposes durable business-processing methods. No business worker is wired in this task.
- A malformed or unsupported event is not acknowledged and currently stops the consumer loop so a poison record cannot be skipped silently. A durable quarantine/DLQ policy is future work.
- Stable message IDs and inbox uniqueness prevent repeating already committed database business effects, but cannot make arbitrary external side effects exactly once.
- The local Kafka topology and its replication/durability properties are unresolved. `AllISRAcks` on a single local broker does not provide broker HA.
