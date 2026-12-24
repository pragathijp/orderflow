# Order API — Task 1.1.1

This document covers the PostgreSQL-backed order acceptance and status retrieval slice. The API still stores `order.created` in the same transaction and does not publish directly to Kafka. Task 1.1.2 adds the separate relay documented in [kafka-infrastructure.md](kafka-infrastructure.md).

## Configuration

| Environment variable | Required | Default / constraints |
|---|---:|---|
| `ORDERFLOW_DATABASE_URL` | Yes | PostgreSQL URL, for example `postgres://orderflow:local-only@127.0.0.1:5432/orderflow?sslmode=disable`. Keep real credentials out of source and docs. |
| `ORDERFLOW_HTTP_ADDRESS` | No | `:8080` |
| `ORDERFLOW_DB_MAX_CONNECTIONS` | No | `10`; integer from 1 to 1000 |
| `ORDERFLOW_DB_CONNECT_TIMEOUT` | No | `5s`; positive Go duration |
| `ORDERFLOW_DB_QUERY_TIMEOUT` | No | `3s`; positive Go duration applied to a complete repository operation/transaction |

The idempotency scope is currently the literal `local`, because authentication/customer identity are unresolved. It prevents duplicates within this local application scope; it is not authentication or a production tenant boundary.

## Apply migrations

The API never runs migrations during startup. Install the pinned standalone Goose CLI once (Go 1.27.4 is compatible with this release):

```powershell
go install github.com/pressly/goose/v3/cmd/goose@v3.28.0
```

Set the database URL and apply the versioned migration explicitly:

```powershell
$env:ORDERFLOW_DATABASE_URL = "postgres://orderflow:local-only@127.0.0.1:5432/orderflow?sslmode=disable"
goose -dir db/migrations postgres $env:ORDERFLOW_DATABASE_URL up
```

The database must already exist. Applying migrations is an operator/deployment step, so multiple API replicas will not race to alter the schema.

## Run the API

With PostgreSQL running locally and migrations applied:

```powershell
$env:ORDERFLOW_DATABASE_URL = "postgres://orderflow:local-only@127.0.0.1:5432/orderflow?sslmode=disable"
$env:ORDERFLOW_HTTP_ADDRESS = ":8080"
go run ./cmd/order-api
```

Startup validates configuration and checks PostgreSQL connectivity. The API does not print the database URL or credentials. PostgreSQL errors return generic service-unavailable responses rather than internal details.

## Create and retrieve an order

Create an order. Currency is normalized to uppercase; item order is retained and is part of the canonical request hash.

```powershell
$body = @{
  customer_reference = "customer-123"
  currency = "USD"
  items = @(
    @{ sku = "SKU-RED-1"; quantity = 2 },
    @{ sku = "SKU-BLUE-2"; quantity = 1 }
  )
} | ConvertTo-Json -Depth 5

$accepted = Invoke-RestMethod `
  -Method Post `
  -Uri "http://127.0.0.1:8080/v1/orders" `
  -Headers @{ "Idempotency-Key" = "local-order-001" } `
  -ContentType "application/json" `
  -Body $body

$accepted
```

The response is `202 Accepted` and includes `order_id`, `state` (`PENDING`), and `correlation_id`. It is returned only after PostgreSQL commits the order, lines, idempotency result, and `order.created` outbox row together.

Retrieve status:

```powershell
Invoke-RestMethod -Method Get -Uri "http://127.0.0.1:8080/v1/orders/$($accepted.order_id)"
```

The response includes order ID, state, currency, items, UTC timestamps, aggregate version, and failure code when present. Unknown valid UUIDs return 404; malformed IDs return 400.

After pricing succeeds, the response also includes the persisted pricing result:

```json
{
  "order_id": "order-uuid",
  "state": "PRICED",
  "currency": "INR",
  "items": [
    {"sku": "SKU-RED-1", "quantity": 2}
  ],
  "aggregate_version": 3,
  "pricing": {
    "result_id": "pricing-result-uuid",
    "quote_id": "quote-identifier",
    "currency": "INR",
    "catalog_version": "catalog-v1",
    "total_paise": 52400,
    "lines": [
      {
        "sku": "SKU-RED-1",
        "quantity": 2,
        "unit_price_paise": 26200,
        "line_total_paise": 52400
      }
    ]
  }
}
```

Monetary values are integer paise and are returned exactly as persisted. Pricing lines are ordered by persisted line number. The `pricing` field is omitted while an order is `PENDING` or `PRICING`, and remains omitted for `FAILED` orders. It is exposed only for a successful, finalized `PRICED` order. GET requests read PostgreSQL only and do not call the pricing provider.

## Idempotency and transaction behavior

`POST /v1/orders` requires `Idempotency-Key`. Requests are validated and normalized before hashing (SHA-256 over canonical JSON). PostgreSQL's primary key on `(scope, idempotency_key)` is authoritative.

- Same key and same normalized payload returns the original stored 202 result, including its order and correlation IDs.
- Same key and different normalized payload returns 409 Conflict.
- Concurrent requests cannot commit duplicate orders: the unique constraint arbitrates them, and a losing transaction rolls back its speculative order and items before reading the winner's stored result.
- The order, items, idempotency row/response, and version-1 `order.created` event are one transaction. If any insert/update or commit fails, the API does not return acceptance.
- The event envelope contains stable event ID, type/schema version, UTC occurrence time, correlation ID, null causation ID, order aggregate ID/version, and order ID/currency/item SKU and quantity data.
- PostgreSQL commit is the durable acceptance point. No Kafka network call is made inside the request or transaction.

Request body is limited to 1 MiB and 100 lines. SKU length is 1–100 characters, customer reference is optional and at most 128 characters, and each quantity must be positive. Currency is checked for three ASCII letters after uppercasing; a full currency registry and pricing rules are outside this task.

## Tests

Unit tests run with:

```powershell
go test ./...
go vet ./...
```

PostgreSQL integration tests use only `ORDERFLOW_TEST_DATABASE_URL`. The test harness requires exactly `127.0.0.1:5434/orderflow_test`. Tests create and drop only a uniquely named schema in that database; they skip when the variable is unset and never substitute an in-memory database. The integration tests apply migrations in that isolated schema and cover concurrent idempotency, outbox persistence, status retrieval, rollback, claim recovery and inbox concurrency.

```powershell
$env:ORDERFLOW_TEST_DATABASE_URL = "postgres://postgres:<local-password>@127.0.0.1:5434/orderflow_test?sslmode=disable"
go test ./internal/platform/postgres -run TestPostgres -count=1
```

## Implemented and deferred scope

Implemented here: `order-api` create/status endpoints, validated environment configuration, pgx connection pool, initial order/outbox migration, PostgreSQL transaction and idempotency behavior, and tests. The second migration adds outbox lease fields and the durable Kafka inbox; it is not run automatically at API startup.

Not implemented here: pricing, inventory reservation, notification delivery, Redis, authentication, Phase 2 retry/circuit-breaker/rate-limiting policies, Docker/Kubernetes assets, and chaos experiments. Kafka relay and reusable inbox infrastructure are covered by Task 1.1.2. Idempotency retention remains unresolved; no automatic expiry/deletion policy is applied.
