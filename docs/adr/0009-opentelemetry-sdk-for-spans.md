# 9. Spans through the OpenTelemetry SDK, behind a small tracing package

**Status:** accepted

## Context

The simulator already forwards a caller's W3C `traceparent` through the outbox, Kafka and the consumer (package `tracectx`), but records no spans of its own, so a trace shows the client and nothing of what the simulator did. Recording spans means generating span ids, sampling, batching finished spans and exporting them in a format collectors read, which for traces is OTLP, a protobuf protocol.

For metrics, ADR 6 kept a small in-repo package instead of the Prometheus client library, because the text exposition format is simple and the simulator needs only a few metric types. Tracing is different: hand-written span export would mean reimplementing sampling, batching and OTLP encoding, and would not interoperate with other instrumentation a reader might add.

## Decision

Use the OpenTelemetry Go API and SDK (`go.opentelemetry.io/otel`, `otel/trace`, `otel/sdk`) for spans, behind a small `internal/tracing` package.

- `tracing.NewProvider` builds the tracer provider from `PAYSIM_TRACES_EXPORTER`: `none` (the default) returns a no-op provider; `stdout` writes finished spans as JSON to stderr through a batching processor. An unknown name fails startup. More exporters are added here, not where spans are recorded.
- Components take a `trace.TracerProvider` explicitly (the HTTP API through `httpapi.WithTracerProvider`) rather than reading the global one, so tests can record spans in memory in parallel.
- Package `tracectx` stays free of OpenTelemetry imports; `tracing.SpanContext` and `tracing.Parent` convert between its `Parent` and an OpenTelemetry span context. Its parsing rules (one header, strict format) still decide which caller contexts are accepted.
- The HTTP layer starts one server span per request, parented by the caller's trace context when it sent a valid one and otherwise starting a trace. The span is named by the matched route pattern, or by the method alone for unmatched requests, and carries the method, route, path and status code; a 5xx response marks it as an error. The server span, not the caller, becomes the parent stored with the request's outbox events.
- The outbox relay (through `Relay.SetTracerProvider`) starts one producer span per published event that has a stored trace context, named `send <topic>` and parented by that context, with the OpenTelemetry messaging attributes for Kafka. The record's `traceparent` header carries the producer span rather than the stored context, as the messaging conventions do, so the consumer's work follows the send in the trace. The spans of a batch end when the batch is acknowledged, or are marked as errors when it fails; a retried batch gets new spans. Events without a trace context, such as those from hold expiry, get no span, because there is no trace to add it to.
- Sampling is the SDK default: follow the caller's sampled flag, and sample every trace the simulator starts.

## Consequences

- The module gains the OpenTelemetry API and SDK and their small dependencies (such as `go-logr`, `google/uuid`, `xxhash`, `golang.org/x/sys`). OTLP export, which needs protobuf and gRPC, is a separate step.
- With tracing off the no-op tracer returns the caller's span context, so the caller's `traceparent` is forwarded unchanged, as before. With tracing on, a request without a `traceparent` starts a trace, so its events carry one.
- Span names and attributes stay bounded: route patterns, never raw paths, as names, and non-standard methods recorded as `_OTHER`.
