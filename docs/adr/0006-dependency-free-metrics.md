# 6. A small in-repo metrics package instead of the Prometheus client library

**Status:** accepted

## Context

The simulator needs Prometheus metrics: request latency, payments by status, outbox lag, consumer retries and the DLQ count. The usual choice is `github.com/prometheus/client_golang`, which brings in `client_model`, `common`, `procfs`, `protobuf` and several smaller modules. The simulator needs a handful of counters, gauges and histograms with fixed label sets, scraped as text; it has no use for protobuf exposition, exemplars, native histograms or process collectors.

## Decision

Keep a small `internal/metrics` package that implements only those metric types and writes the [text exposition format](https://prometheus.io/docs/instrumenting/exposition_formats/) (version 0.0.4), which Prometheus and compatible scrapers read. `cmd/paysim` creates one `Registry` and passes it to the components that record metrics; the HTTP API serves it at `GET /metrics`.

Rules the package enforces:

- Metric and label names are validated at registration; registering a name twice panics, as does observing with the wrong number of label values. These are programming errors, caught by the first test that touches the code.
- Series and metrics are written in a stable order, so the output can be compared in tests.
- Label values come from bounded sets only. The HTTP histogram is labelled by the matched route pattern and status code, never the raw path; requests no pattern matched share the `unmatched` route.

## Consequences

- No new module dependencies, and the exposition is covered by golden-output tests.
- Only the metric types written here exist. If the simulator needs something the format supports but the package does not (summaries, exemplars, OpenMetrics), switching to `client_golang` is a contained change: metrics are created in one place and recorded through small types.
- Process and Go runtime metrics (`go_*`, `process_*`) that `client_golang` provides by default are not exported.
