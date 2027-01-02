# Payment Simulator

[![CI](https://github.com/xeeshan16/payment-simulator/actions/workflows/ci.yml/badge.svg)](https://github.com/xeeshan16/payment-simulator/actions/workflows/ci.yml)

A small payment service built to get the hard parts of money movement right: **idempotent requests, concurrent transfers without deadlocks or lost updates, a double-entry ledger, and reliable event publishing through a transactional outbox to an idempotent Kafka consumer with a dead-letter topic.**

All data is synthetic. Nothing here comes from, or connects to, a real payment system.

## What it demonstrates

| Problem | How it's handled | Proven by |
| --- | --- | --- |
| A client retries after a timeout | `Idempotency-Key` is claimed in the same transaction as the transfer; a retry gets the original response (`200`, `Idempotent-Replayed: true`) | `TestRetryWithSameKeyReplaysOriginalResponse` |
| 40 identical requests arrive at once | The key's primary key makes concurrent claims queue behind the first; exactly one payment is created | `TestConcurrentRequestsWithSameKeyCreateOnePayment` |
| A retry arrives while the first request is still running | The retry waits on the key, but only up to `PAYSIM_IDEMPOTENCY_KEY_WAIT` (5s); then it gets `409 idempotency_key_in_progress` and nothing is written. Account row locks are not bounded | `TestKeyHeldTooLongReturnsInProgress`, `TestKeyWaitTimeoutDoesNotApplyToAccountLocks` |
| Same key, different request | Request is hashed and compared; mismatch returns `422 idempotency_key_reused` | `TestReusingKeyForDifferentRequestFails` |
| Text that Postgres can't store, or that hashes like other text | Owner, reference and reason must be UTF-8 without NUL characters, or the request gets `400 invalid_request` before any transaction starts. Fuzz targets check that every accepted request is storable and normalizes idempotently, and that two requests hash alike only if they normalize to the same request | `FuzzPaymentRequestHash`, `FuzzCreatePaymentRequestNormalize` |
| A key reused a day later | Keys expire after 24 hours; the claim takes over an expired key, so the request is processed as new. A pruner deletes expired keys in batches | `TestExpiredKeyIsProcessedAsNewRequest`, `TestKeyPrunerDeletesOnlyExpiredKeys` |
| Opposite transfers between the same accounts | Rows are locked in a fixed order (by id), so lock cycles can't form | `TestConcurrentTransfersPreserveInvariants` |
| Overdraft / lost update under contention | `SELECT … FOR UPDATE` plus a `CHECK` constraint; insufficient funds is a recorded *rejection*, not an error | same test, plus ledger invariants |
| Money created or destroyed by a bug | Every movement is a balanced double-entry journal; opening balances are funded from a per-currency system account so the whole ledger sums to zero | `checkInvariants` runs after every test |
| Event lost if the app crashes after commit | Transactional outbox: the event row commits with the payment; a relay publishes it afterwards | `TestFailedPublishIsRetried` |
| Several relay instances | Rows are claimed with `FOR UPDATE SKIP LOCKED`; each event is published once | `TestConcurrentRelaysPublishEachEventOnce` |
| Kafka redelivers a message | Consumer records `event_id` in the same transaction as its side effect; duplicates are no-ops | `TestDuplicateDeliveryIsAppliedOnce` |
| Poison or permanently failing message | Bounded retries with backoff, then the record goes to `payments.events.dlq` with diagnostic headers, and the partition keeps moving | `TestRetriesAndDeadLetters` |
| Database or downstream service down while consuming | Connection-level Postgres errors, and handler errors wrapping `consumer.ErrUnavailable`, are not the record's fault: after the retries, only that partition is paused and its record retried with backoff (up to 30s apart), in order, while other partitions keep flowing. Nothing healthy is dead-lettered | `TestInfrastructureErrorPausesOnlyThatPartition` |

Two of these tests were checked against deliberately broken code: removing the lock ordering makes the concurrency test fail with Postgres deadlocks (`40P01`), and removing the row locks makes it fail on the ledger invariants.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|POST /v1/payments<br/>Idempotency-Key| API[HTTP API]
    subgraph TX[One Postgres transaction]
      direction TB
      K[(idempotency_keys)]
      A[(accounts<br/>locked in id order)]
      L[(ledger_entries)]
      P[(payments)]
      O[(outbox_events)]
    end
    API --> TX
    R[Outbox relay<br/>FOR UPDATE SKIP LOCKED] -->|poll| O
    R -->|produce, acks=all| T[[Kafka: payments.events]]
    T --> N[Notifications consumer]
    N -->|event_id dedupe + side effect,<br/>one transaction| DB[(processed_events<br/>notifications)]
    N -->|poison record, after N attempts| D[[payments.events.dlq]]
```

### Request flow

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Service
    participant DB as Postgres
    C->>S: POST /v1/payments (Idempotency-Key: k)
    S->>DB: BEGIN
    S->>DB: INSERT idempotency_keys(k, hash) ON CONFLICT DO UPDATE only if expired (> 24h)
    alt key already used
        DB-->>S: 0 rows (waits up to 5s for the first request to finish)
        S->>DB: SELECT stored hash and response
        S-->>C: 200 original response, 422 if hash differs, or 409 if the wait timed out
    else new or expired key
        S->>DB: SELECT … FOR UPDATE both accounts, ordered by id
        S->>DB: UPDATE balances, INSERT 2 ledger entries (or record rejection)
        S->>DB: INSERT payment, INSERT outbox event, store response on key
        S->>DB: COMMIT
        S-->>C: 201 payment
    end
```

Design decisions and their trade-offs are written up in [`docs/adr`](docs/adr).

## API

| Method | Path | Notes |
| --- | --- | --- |
| `POST` | `/v1/accounts` | `{"owner","currency","opening_balance"}`; amounts are integer minor units |
| `GET` | `/v1/accounts/{id}` | |
| `GET` | `/v1/accounts/{id}/payments` | Payments sent and received, newest first. `?limit=` (1-100, default 50) and `?cursor=`; returns `{"payments":[…],"next_cursor":"…"}` |
| `POST` | `/v1/payments` | Requires `Idempotency-Key`. `{"from_account","to_account","amount","currency","reference"}` |
| `GET` | `/v1/payments/{id}` | |
| `POST` | `/v1/payments/{id}/refunds` | Requires `Idempotency-Key`. `{"amount","reason"}`; full or partial, in the payment's currency, any number of times up to the payment's amount ([ADR 7](docs/adr/0007-refunds-as-new-journals.md)) |
| `GET` | `/v1/refunds/{id}` | |
| `POST` | `/v1/authorizations` | Requires `Idempotency-Key`. Same body as a payment; holds the amount from the payer for 7 days ([ADR 8](docs/adr/0008-holds-through-a-holding-account.md)) |
| `GET` | `/v1/authorizations/{id}` | |
| `POST` | `/v1/authorizations/{id}/capture` | No body or key. Pays the full held amount to the payee as a completed payment, named by `payment_id` |
| `POST` | `/v1/authorizations/{id}/void` | No body or key. Releases the hold back to the payer |
| `GET` | `/healthz` | |
| `GET` | `/metrics` | Prometheus text format; see [Metrics](#metrics) |
| `GET` | `/openapi.json` | [OpenAPI 3.1 document](internal/httpapi/openapi.json) for this API |

The OpenAPI document is written by hand and checked by the tests, so it fails CI when it drifts from the handlers: its paths must be exactly the registered routes, its schemas must list the fields of the Go types they describe, and the requests and responses of the integration tests and of the HTTP unit tests are validated against it.

```bash
curl -s -XPOST localhost:8080/v1/payments \
  -H 'Idempotency-Key: order-1001' \
  -d '{"from_account":"<alice>","to_account":"<bob>","amount":2500,"currency":"AED","reference":"invoice 1001"}'
```

```bash
curl -s -XPOST localhost:8080/v1/payments/<payment>/refunds \
  -H 'Idempotency-Key: refund-1001' \
  -d '{"amount":1000,"reason":"damaged item"}'
```

A new payment or refund returns `201`; a retry with the same key returns the original body with `200` and `Idempotent-Replayed: true`. Like a payment, a refund the recipient can no longer cover is created with `"status":"rejected"` and `"failure_reason":"insufficient_funds"`, not returned as an error. Payments and refunds share one key namespace, so reusing a payment's key for a refund is a key reuse. The sample notifications consumer tells both sides of the original payment about a completed refund, and only the recipient about a rejected one.

```bash
curl -s -XPOST localhost:8080/v1/authorizations \
  -H 'Idempotency-Key: booking-1001' \
  -d '{"from_account":"<alice>","to_account":"<bob>","amount":2500,"currency":"AED","reference":"booking 1001"}'
curl -s -XPOST localhost:8080/v1/authorizations/<authorization>/capture
```

A new authorization returns `201` (`"status":"authorized"` with `expires_at`, or `"rejected"` with `insufficient_funds`), and a retry with the same key replays it like a payment; authorizations share the key namespace with payments and refunds. Capture and void return `200` with the closed authorization. They need no key because the authorization's state makes them idempotent: repeating the call that closed it returns the same body with `Idempotent-Replayed: true` and moves nothing. Holds still open after `expires_at` are released in the background as `expired`. The sample notifications consumer tells the payer about every authorization outcome (held, declined, voided, expired); a capture notifies both sides like any payment.

Account payments are paged with a keyset, not an offset: pass the `next_cursor` of one page as `cursor` to get the next, until a page comes back without one. The cursor is opaque and points just after the last payment returned, so pages stay fast deep into a long history and do not shift or repeat when new payments arrive; payments made after the first page was read show up on a fresh first page.

Errors use one shape: `{"code":"idempotency_key_reused","message":"…"}` with `400` (invalid request, including a bad `limit` or `cursor`), `404`, `409` (a request with the same key is still in progress; retry later), or `422` (currency mismatch, key reuse, `payment_not_refundable` for a rejected payment, `refund_exceeds_payment` for more than is left to refund, `authorization_not_open` to capture or void a hold that is rejected or already closed the other way, `authorization_expired` to capture a hold past its expiry). Errors do not consume the idempotency key.

## Running it

**Everything in Docker:**

```bash
docker compose up --build      # Postgres 18, Kafka (KRaft), simulator on :8080
```

**Tests** need a Postgres the tests can create databases in. Kafka is provided in-process by [kfake](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kfake), so no broker is needed:

```bash
docker compose up -d postgres
make test                       # go test -race ./...
```

Without `PAYSIM_TEST_DATABASE_URL`, integration tests are skipped rather than failing. CI always runs them against a real Postgres service container.

The HTTP layer also has unit tests against a fake service in `internal/httpapi/handler_test.go`, which need no database: they check what each handler passes to the service, how replays and every service error map to status codes, that undecodable bodies and bad limits never reach the service, and that the caller's `traceparent` reaches the service's context.

`go test` also runs the seed corpus of the fuzz targets for request validation and the idempotency hash in `internal/payment/fuzz_test.go`; they need no database. To explore beyond the seeds:

```bash
go test ./internal/payment -run '^$' -fuzz FuzzPaymentRequestHash -fuzztime 1m
```

| Variable | Default |
| --- | --- |
| `PAYSIM_DATABASE_URL` | required |
| `PAYSIM_KAFKA_BROKERS` | `localhost:9092` |
| `PAYSIM_HTTP_ADDR` | `:8080` |
| `PAYSIM_TOPIC` / `PAYSIM_DLQ_TOPIC` | `payments.events` / `payments.events.dlq` |
| `PAYSIM_CONSUMER_GROUP` | `paysim-notifications` |
| `PAYSIM_IDEMPOTENCY_KEY_WAIT` | `5s`: how long a payment request waits for a concurrent request with the same key before returning `409`; `0` waits indefinitely |
| `PAYSIM_OUTBOX_RETENTION` | `168h`: published outbox rows older than this are pruned in batches; `0` keeps them forever |
| `PAYSIM_TRACES_EXPORTER` | `none`: record no spans; `stdout` writes HTTP server and relay publish spans as JSON to stderr (see [Tracing](#tracing)) |

## Metrics

`GET /metrics` serves Prometheus metrics in the text exposition format, from a small in-repo registry rather than the Prometheus client library ([ADR 6](docs/adr/0006-dependency-free-metrics.md)):

| Metric | Type | Labels |
| --- | --- | --- |
| `paysim_http_request_duration_seconds` | histogram, 1 ms to 10 s buckets | `route` (matched pattern such as `GET /v1/payments/{id}`, or `unmatched`), `code` |
| `paysim_payments_total` | counter | `status` (`completed` or `rejected`) |
| `paysim_outbox_lag_seconds` | gauge | none |
| `paysim_consumer_retries_total` | counter | `consumer` (name such as `notifications`) |
| `paysim_consumer_dead_lettered_total` | counter | `consumer` |

The route label is the pattern, not the path, so ids in URLs do not create new series. `paysim_payments_total` counts payments decided by `POST /v1/payments` in this process; idempotent replays and requests rejected before a payment is created (validation, unknown account, key reuse) are not counted, and both statuses are exported at zero from the first scrape. `paysim_outbox_lag_seconds` is the age of the oldest unpublished outbox event by the database clock, sampled every 5 seconds, and `0` when nothing is waiting; a value that keeps growing means the relay is behind or cannot reach Kafka. `paysim_consumer_retries_total` counts failed handling attempts that will be tried again, after a backoff or when a paused partition resumes; a record that fails `MaxAttempts` times and is dead-lettered adds one less than its attempts, and duplicate deliveries are not failures. `paysim_consumer_dead_lettered_total` counts records actually published to the dead-letter topic, including ones that could not be decoded. Both are exported at zero from the first scrape; a rising dead-letter count means records need a look and possibly a [replay](#replaying-dead-lettered-events).

## Tracing

A request may carry a [W3C `traceparent`](https://www.w3.org/TR/trace-context/) header. The request's trace context is stored with the outbox event it writes, published as a `traceparent` Kafka header, and put back into the context of the consumer's handler, so a trace can be followed across the outbox hop. The consumer's retry and dead-letter log lines carry its `trace_id`, and dead-lettered and replayed records keep the header.

With `PAYSIM_TRACES_EXPORTER=stdout`, every HTTP request is recorded as a server span with the OpenTelemetry SDK ([ADR 9](docs/adr/0009-opentelemetry-sdk-for-spans.md)) and written as JSON to stderr, apart from the JSON logs on stdout. The span continues the caller's trace, or starts one when the request has no usable `traceparent`, and it becomes the parent stored with the request's events. It is named by the route pattern, such as `POST /v1/payments`, and carries `http.request.method`, `http.route`, `url.path` and `http.response.status_code`; a 5xx response marks it as an error.

The relay then publishes each traced event under a producer span, `send payments.events`, parented by the event's stored trace context. It carries `messaging.system.name`, `messaging.operation.type` and `messaging.operation.name`, `messaging.destination.name`, the event id as `messaging.message.id` and the record key as `kafka.message.key`, and it is marked as an error when the publish fails. The record's `traceparent` header names this span, so the trace runs request, send, consume. Events without a trace context are published without a span. The consumer records no spans yet.

With the default `none`, no spans are recorded: the caller's value is forwarded as it is and the simulator never starts a trace of its own. Either way, a malformed or repeated header is ignored and the request is processed normally; `tracestate` is not forwarded. Events written by background jobs, such as hold expiry, have no trace context.

## Replaying dead-lettered events

Once the cause of a dead-lettered event is fixed, `cmd/dlqreplay` re-publishes it to the main topic. It reads the dead-letter topic up to its current end, selects records by event id (from the `event-id` header, or the payload's `event_id` when the header is missing) or takes them all, and publishes each with its original key, value and headers, minus the `dlq-*` diagnostics and plus a `dlq-replayed-from` header naming the dead-letter record. The key keeps the record on its original partition, and the consumer's `processed_events` dedupe means a replayed event is applied at most once, even if it is replayed twice. Dead-letter records are left in place.

```bash
go run ./cmd/dlqreplay -all -dry-run                        # list what is in the DLQ, publish nothing
go run ./cmd/dlqreplay -event-id 0193f6c2-...,0193f6c3-...  # replay selected events
```

Brokers and topics default to `PAYSIM_KAFKA_BROKERS`, `PAYSIM_TOPIC` and `PAYSIM_DLQ_TOPIC`. The command exits non-zero if any requested event id is not in the dead-letter topic. Replaying a record that cannot be decoded sends it straight back to the DLQ, so select events by id unless the whole topic is known to be fixable.

## Reconciling the ledger

The ledger is the source of truth and `accounts.balance` is a cache of it. `cmd/reconcile` recomputes every balance from `ledger_entries` and reports accounts whose cached balance has drifted, journals whose entries do not sum to zero, and currencies whose entries do not sum to zero (a journal that balances but mixes currencies). It reads one repeatable-read snapshot and writes nothing, so it can run against a live database: balances and entries are written in the same transaction, so an in-flight payment never shows up as drift.

```bash
PAYSIM_DATABASE_URL=postgres://postgres:postgres@localhost:5432/paysim?sslmode=disable go run ./cmd/reconcile
```

Each finding is one line, such as `balance drift: account=... kind=customer currency=AED balance=105 ledger=100 diff=+5`, followed by a summary line with the number of accounts and journals checked. The command exits non-zero when it finds any, so it can run as a scheduled check. It reports and never corrects: a drift means a bug or a manual edit to investigate, not a number to overwrite.

## Matching a settlement file

A processor reports what it settled each day in a settlement file, and that file has to agree with the ledger. `cmd/settlement generate` simulates one for a UTC day from the `payments` table: a `payment_id,currency,amount` CSV with a line for every payment completed that day (amounts in minor units; rejected payments moved no money and are left out, and a captured authorization appears as the payment its capture created). `cmd/settlement match` reads a file and compares each line with what the ledger journalled for that day's completed payments, the amount credited and the currency of the credited account:

```bash
export PAYSIM_DATABASE_URL=postgres://postgres:postgres@localhost:5432/paysim?sslmode=disable
go run ./cmd/settlement generate -day 2026-12-16 -out settlement-2026-12-16.csv
go run ./cmd/settlement match -day 2026-12-16 -file settlement-2026-12-16.csv
```

`-day` defaults to yesterday. Each finding is one line: `unmatched` (a line naming no payment completed in the ledger that day), `missing` (a completed payment the file leaves out), `mismatched` (currency or amount differ, such as `mismatched: payment=... file=AED 45 ledger=AED 40`) or `duplicate` (a payment repeated in the file), followed by a summary. `match` exits non-zero when it finds any, and rejects a malformed file outright, naming the line, rather than matching part of it. Refunds are journals of their own and do not change what a payment settled. Both subcommands only read the database.

## Load testing

`cmd/loadgen` opens a fresh set of synthetic accounts on a running simulator, then sends concurrent `POST /v1/payments` requests (each with a unique `Idempotency-Key`) and reports throughput, p50/p95/p99/max latency and outcomes (`completed`, `rejected`, `http_<status>`, `transport_error`):

```bash
docker compose up --build -d
go run ./cmd/loadgen -accounts 100 -workers 32 -duration 30s
# contention on popular accounts: 80% of transfers touch one of 2 hot accounts
go run ./cmd/loadgen -accounts 100 -workers 32 -duration 30s -hot-accounts 2 -hot-ratio 0.8
```

Run `go run ./cmd/loadgen -h` for every flag (`-requests`, `-max-amount`, `-opening-balance`, `-seed`, …). Latency is measured client-side per request.

### Results

Measured by the [Benchmark workflow](.github/workflows/bench.yml) ([run 44987677746](https://github.com/xeeshan16/payment-simulator/actions/runs/44987677746)), which starts the `docker compose` stack on a GitHub-hosted runner and runs both scenarios for 30 s each with 32 workers and 100 fresh accounts:

| Scenario | Requests | Throughput | p50 | p95 | p99 | max | Outcomes |
| --- | --: | --: | --: | --: | --: | --: | --- |
| Uniform (`-seed 1`) | 45,154 | 1,505.0 req/s | 18.54 ms | 30.32 ms | 53.68 ms | 140.02 ms | all `completed` |
| Hot: 80% touch 1 of 2 accounts (`-seed 2`) | 36,352 | 1,211.5 req/s | 23.80 ms | 36.58 ms | 54.90 ms | 526.74 ms | all `completed` |

Hardware: 4 vCPUs (Intel Xeon Platinum 8573C), 15 GiB RAM, Linux 7.0 (Azure), Docker Compose v5.1.3. Postgres, Kafka, the simulator and loadgen all share that one machine, with default Postgres settings. Treat these as a baseline for comparing changes, not as a capacity figure: GitHub-hosted runners vary in CPU model between runs, so compare numbers from the same run or several runs. Contention on two hot accounts cost about 20% of throughput and raised the tail (max 527 ms) in this run, as expected when transfers touching the same account queue on its row lock.

To reproduce, trigger the workflow from the Actions tab (duration and workers are inputs). Use a different `-seed` for each run against the same database: Idempotency-Keys are derived from the seed, so repeating one turns the second run into key-reuse `422`s.

## Project layout

```
cmd/paysim            wiring: config, HTTP server, relay, pruners, hold expirer, consumer, graceful shutdown
cmd/loadgen           HTTP load generator: concurrent transfers, hot-account skew, latency percentiles
cmd/dlqreplay         re-publish selected dead-lettered records to the main topic
cmd/reconcile         recompute balances from the ledger and report drift
cmd/settlement        generate a simulated daily settlement file and match it against the ledger
internal/payment      accounts, transfers, two-phase holds and their expiry, ledger and its reconciliation, settlement matching, idempotency and key expiry, outbox writes
internal/outbox       relay: claim → publish → mark published; pruner for published rows; lag monitor
internal/consumer     at-least-once consumer with dedupe, retries, partition pause, DLQ; retry and DLQ metrics
internal/dlq          dead-letter replay: read the DLQ to its end, select, re-publish
internal/kafka        franz-go publisher
internal/httpapi      JSON/HTTP handlers, error mapping, OpenAPI document, request and payment metrics
internal/metrics      dependency-free metrics registry, Prometheus text exposition
internal/tracectx     W3C trace context: parse traceparent, carry it in a context
internal/tracing      OpenTelemetry tracer provider from config; conversions to and from tracectx
internal/db           pool + embedded SQL migrations
```

## Status and roadmap

This is the first slice: synchronous transfers, the outbox pipeline and one sample consumer. Load-test results, Prometheus metrics, full and partial refunds and two-phase payments (authorize, capture, void, expiry, notifications) are in place, as is reconciliation: a ledger check and matching a simulated settlement file. The caller's trace context follows an event across the outbox into Kafka and the consumer, and HTTP requests and relay publishes can be recorded as OpenTelemetry spans. An OpenAPI document describes the HTTP API and is checked against the handlers in CI, and fuzz targets cover request validation and the idempotency hash. The HTTP layer is also unit-tested against a fake service. Next up are consumer spans and an OTLP exporter. See [ROADMAP.md](ROADMAP.md).

Built with Go 1.26, PostgreSQL, [pgx](https://github.com/jackc/pgx) and [franz-go](https://github.com/twmb/franz-go).
