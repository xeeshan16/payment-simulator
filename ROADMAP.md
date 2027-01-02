# Roadmap

Small, independently shippable tasks, roughly in priority order. Each should land as one pull request with tests, and leave `go test -race ./...` green.

## Done

- [x] Accounts with opening balances funded by a per-currency system account
- [x] Synchronous transfers with idempotency keys, lock ordering and a double-entry ledger
- [x] Transactional outbox, relay with `SKIP LOCKED`, franz-go publisher
- [x] Idempotent consumer with retries and a dead-letter topic
- [x] Invariant checks after every test; race-detector CI against real Postgres
- [x] `cmd/loadgen`: concurrent transfers over HTTP with configurable accounts, workers and hot-account skew; reports throughput and p50/p95/p99 latency
- [x] Results table in the README from a manually triggered benchmark workflow, with runner hardware and settings
- [x] Prune published outbox rows older than a retention window
- [x] Expire idempotency keys after 24 hours, and prune expired keys
- [x] Bound the wait on an in-flight idempotency key with a lock timeout; return `409 Conflict` instead of waiting indefinitely
- [x] Consumer: pause the partition on infrastructure errors, dead-letter only poison messages
- [x] DLQ replay tool: re-publish selected dead-lettered records to the main topic
- [x] Prometheus metrics: request latency histogram, payments by status, outbox lag (oldest unpublished event age), consumer retries and DLQ count
  - [x] `GET /metrics` in the Prometheus text format, and a request latency histogram by route pattern and status code ([ADR 6](docs/adr/0006-dependency-free-metrics.md))
  - [x] Payments by status: `paysim_payments_total{status}`, counted when the API decides a payment
  - [x] Outbox lag: `paysim_outbox_lag_seconds`, the age of the oldest unpublished event, sampled every 5 seconds
  - [x] Consumer retries and DLQ count: `paysim_consumer_retries_total{consumer}` and `paysim_consumer_dead_lettered_total{consumer}`

## Next

### Operability
- [ ] OpenTelemetry tracing, with trace context propagated through the outbox into Kafka headers and continued in the consumer
  - [x] Propagation: accept a W3C `traceparent` over HTTP, store it with the outbox event, publish it as a Kafka header and carry it in the consumer's handler context and logs
  - [ ] Spans: record and export HTTP, relay publish and consumer spans with the OpenTelemetry SDK, parented by the propagated context
    - [x] HTTP server spans with the SDK, parented by the caller's `traceparent` and stored as the parent of the request's events; `PAYSIM_TRACES_EXPORTER=stdout` ([ADR 9](docs/adr/0009-opentelemetry-sdk-for-spans.md))
    - [x] Relay publish spans, parented by the event's stored trace context, whose context the Kafka record carries ([ADR 9](docs/adr/0009-opentelemetry-sdk-for-spans.md))
    - [ ] Consumer spans, parented by the record's trace context
    - [ ] OTLP exporter (`PAYSIM_TRACES_EXPORTER=otlp`)

### Payments domain
- [x] Refunds: full and partial, as new journals referencing the original payment; never mutate the original entries
  - [x] Service: `RefundPayment` and `GetRefund`, full and partial refunds as new journals, idempotent, with refund outbox events ([ADR 7](docs/adr/0007-refunds-as-new-journals.md))
  - [x] HTTP: `POST /v1/payments/{id}/refunds` (requires `Idempotency-Key`) and `GET /v1/refunds/{id}`, with README API docs
  - [x] Sample consumer: notifications for `refund.completed` and `refund.rejected`
- [x] Two-phase payments: authorize (hold funds) then capture or void, with an expiry for stale holds
  - [x] Service: `AuthorizePayment` and `GetAuthorization`; holds are journals into a per-currency holding account, idempotent, with authorization outbox events ([ADR 8](docs/adr/0008-holds-through-a-holding-account.md))
  - [x] Service: `CaptureAuthorization` (a completed payment from the holding account to the payee) and `VoidAuthorization` (release back to the payer), idempotent by state ([ADR 8](docs/adr/0008-holds-through-a-holding-account.md))
  - [x] Expiry: `HoldExpirer` releases holds past `expires_at` in the background, as `expired` with an `authorization.expired` event ([ADR 8](docs/adr/0008-holds-through-a-holding-account.md))
  - [x] HTTP: `POST /v1/authorizations` (requires `Idempotency-Key`), `GET /v1/authorizations/{id}`, and `POST /v1/authorizations/{id}/capture` and `/void`, with README API docs
  - [x] Sample consumer: notifications for authorization outcomes
- [x] Reconciliation job: recompute balances from the ledger and report drift; simulate a settlement file and match it
  - [x] `cmd/reconcile`: recompute every balance from the ledger in one read-only snapshot; report balance drift, unbalanced journals and per-currency imbalances; exit non-zero on drift
  - [x] `cmd/settlement`: generate a simulated settlement file for a UTC day's completed payments, match it against the ledger and report unmatched, missing, mismatched and duplicate lines; exit non-zero on any
- [x] Pagination: `GET /v1/accounts/{id}/payments` with keyset pagination

### Quality
- [x] OpenAPI spec for the HTTP API, checked in CI against the handlers: served at `GET /openapi.json`; routes, schemas and integration-test traffic must match it
- [x] Fuzz test for request validation and the idempotency hash: accepted requests are storable and normalize idempotently, and two requests hash alike only if they normalize alike
- [x] Unit tests for the HTTP layer with a fake service (no database), alongside the existing integration tests
