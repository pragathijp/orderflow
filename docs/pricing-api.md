# Mock pricing API

The local `mock-external-api` is a deterministic, SKU-based pricing service for OrderFlow. It is a standalone HTTP service and has no PostgreSQL or broker dependency. Catalog prices are loaded once at startup and are immutable for that process lifetime.

## Endpoint

`POST /v1/quotes` accepts `application/json` and requires the `Idempotency-Key` header.

```json
{
  "order_id": "4a9ceaad-6e65-4c84-b716-0c2b9f46f390",
  "pricing_attempt_id": "57afcf98-7c9e-4b09-b1d0-0f5b587344ae",
  "currency": "INR",
  "items": [
    {"line_number": 1, "sku": "SAMPLE-TEA-001", "quantity": 2},
    {"line_number": 2, "sku": "SAMPLE-MUG-001", "quantity": 1}
  ]
}
```

For the example catalog, the response is:

```json
{
  "quote_id": "quote-<deterministic-sha256-hex>",
  "order_id": "4a9ceaad-6e65-4c84-b716-0c2b9f46f390",
  "pricing_attempt_id": "57afcf98-7c9e-4b09-b1d0-0f5b587344ae",
  "currency": "INR",
  "catalog_version": "local-sample-v1",
  "items": [
    {"line_number": 1, "sku": "SAMPLE-TEA-001", "quantity": 2, "unit_price_paise": 1250, "line_total_paise": 2500},
    {"line_number": 2, "sku": "SAMPLE-MUG-001", "quantity": 1, "unit_price_paise": 49900, "line_total_paise": 49900}
  ],
  "total_paise": 52400
}
```

The `quote_id` is derived deterministically from the logical pricing attempt UUID. Monetary values are integer paise (`BIGINT`-compatible signed 64-bit values); no floating-point calculation or rounding is performed. For every item, line total is `unit_price_paise * quantity`; total is the sum of line totals. Overflow is rejected. There are no discounts, taxes, shipping charges, or dynamic pricing.

## Idempotency

The exact key format is:

```text
pricing-attempt:<lowercase-pricing-attempt-uuid>:<lowercase-sha256-hex>
```

The SHA-256 digest is computed over compact JSON for the validated request, with items sorted by `line_number` and fields serialized in the request struct order (`order_id`, `pricing_attempt_id`, `currency`, `items`). The header's UUID must equal the request's `pricing_attempt_id`; the digest must match the request content. Thus, a changed attempt identity or changed request content under the same header is rejected with `409 idempotency_conflict`. Item order does not affect the canonical key or response order.

The service is deterministic and side-effect-free; it does not keep an idempotency database or claim durable idempotency storage. Identical requests with an unchanged catalog yield the same quote. The catalog must remain unchanged for the lifetime of a logical pricing attempt, including worker recovery. The response includes `catalog_version` so callers can record which catalog produced a quote.

The wire types and canonical idempotency-key helper are shared from `internal/pricingcontract`; the mock API retains its endpoint, JSON shape, validation and deterministic behavior. New orders are accepted in INR only.

## B1 persistence contract

Migration `000003_pricing.sql` adds `pricing_attempts`, `pricing_results`, and `pricing_result_lines`. `pricing_attempts.request_attempt_count` counts persisted HTTP dispatch authorizations, not durable inbox claims; a worker must increment it immediately before dispatch and preserve the attempt ID/key across recovery. `pricing_results` stores integer paise and catalog version; line rows are tied both to the result and the original order line. Unique constraints prevent multiple quote results for one logical attempt and duplicate quote IDs. Migration `000004_consumer_quarantine.sql` adds the `QUARANTINED` inbox state and a Kafka-coordinate-keyed raw message quarantine table. Migration `000008_consumer_dispositions.sql` adds a structured disposition record tied to an inbox event. The pricing worker uses reason `unsupported_currency` for non-INR order events, atomically records the disposition and moves the inbox row to `QUARANTINED`; it does not create a pricing attempt, call the API, mark the order failed, or emit `pricing.failed`.

Pricing event data contracts (the envelope carries aggregate version) are:

```json
{"order_id":"<order UUID>","pricing_result_id":"<result UUID>","currency":"INR","total_paise":2500}
```

for `pricing.completed`, and

```json
{"order_id":"<order UUID>","failure_code":"unknown_sku","retryable":false,"attempt_count":1}
```

for terminal `pricing.failed`. `attempt_count` denotes actual dispatched HTTP requests, not inbox claim attempts. The event validator checks these contracts; atomic result/order/inbox/outbox commits are reserved for B3.

## Catalog format

The service reads a JSON file at startup:

```json
{
  "version": "local-sample-v1",
  "description": "Illustrative local development prices only; not production prices.",
  "prices": [
    {"sku": "SAMPLE-TEA-001", "unit_price_paise": 1250},
    {"sku": "SAMPLE-MUG-001", "unit_price_paise": 49900}
  ]
}
```

These are clearly labelled sample values, not production SKU prices. Catalog versions must be nonempty, trimmed, and bounded; SKUs must be unique, trimmed, nonempty, and at most 100 bytes; prices must be positive JSON integers in paise. Catalog files are limited to 4 MiB and 10,000 entries. Empty catalogs, duplicate SKUs, invalid prices, unknown fields, and malformed JSON fail startup. The catalog is copied into an internal map and cannot be changed while the server runs.

## Validation and error mapping

Errors use this shape:

```json
{
  "error": {
    "code": "unknown_sku",
    "message": "A requested SKU is not present in the pricing catalog",
    "retryable": false
  }
}
```

| HTTP status | Codes / cases | Retryable |
|---|---|---|
| `400` | `malformed_json`, `invalid_idempotency_key` | No |
| `404` | `not_found` | No |
| `405` | `method_not_allowed` | No |
| `409` | `idempotency_conflict` | No |
| `413` | `request_too_large` | No |
| `415` | `unsupported_media_type` | No |
| `422` | `invalid_order_id`, `invalid_pricing_attempt_id`, `unsupported_currency`, `invalid_items`, `invalid_line_number`, `duplicate_line_number`, `invalid_sku`, `invalid_quantity`, `unknown_sku`, `arithmetic_overflow` | No |
| `500` | `internal_error` | Yes |

The endpoint requires `Content-Type: application/json` and validates UUIDs, INR currency, a nonempty list of at most 100 items, unique positive line numbers, trimmed nonempty SKUs of at most 100 bytes, positive quantities, the configured body-size limit, and exact idempotency key. Responses do not include stack traces, filesystem paths, secrets, or request contents.

## Configuration

| Environment variable | Default | Purpose |
|---|---|---|
| `ORDERFLOW_MOCK_API_ADDRESS` | `:8081` | HTTP listen address. |
| `ORDERFLOW_PRICING_CATALOG_PATH` | `config/pricing-catalog.example.json` | Catalog file path, relative to the process working directory when relative. |
| `ORDERFLOW_MOCK_API_MAX_REQUEST_BYTES` | `1048576` | Maximum request body size; accepted range is 1 byte to 8 MiB. |
| `ORDERFLOW_MOCK_API_READ_TIMEOUT` | `5s` | Server read timeout. |
| `ORDERFLOW_MOCK_API_WRITE_TIMEOUT` | `10s` | Server write timeout. |
| `ORDERFLOW_MOCK_API_IDLE_TIMEOUT` | `60s` | Keep-alive idle timeout. |
| `ORDERFLOW_MOCK_API_SHUTDOWN_TIMEOUT` | `10s` | Graceful shutdown deadline. |

The server also uses a 5-second read-header timeout and a 16 KiB maximum header size. Startup fails clearly if configuration or catalog loading/validation fails. Shutdown responds to interrupt and SIGTERM and is bounded by the configured deadline.

## Run locally

From the repository root in PowerShell:

```powershell
$env:ORDERFLOW_MOCK_API_ADDRESS = ":8081"
go run ./cmd/mock-external-api
```

Override the catalog with `ORDERFLOW_PRICING_CATALOG_PATH`. Run the isolated API and configuration tests with:

```powershell
go test ./internal/mockapi ./internal/platform/config
```
