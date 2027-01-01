// Package tracing builds the OpenTelemetry tracer provider and converts
// between its span contexts and the trace context that package tracectx
// carries through the outbox and Kafka.
package tracing

import (
	"context"
	"fmt"
	"io"

	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/xeeshan16/payment-simulator/internal/tracectx"
)

// Exporter names accepted by NewProvider.
const (
	// ExporterNone records no spans; trace context is still forwarded.
	ExporterNone = "none"
	// ExporterStdout writes finished spans as JSON, one object per span.
	ExporterStdout = "stdout"
)

// ServiceName is the service.name resource attribute of every span.
const ServiceName = "paysim"

// NewProvider returns a tracer provider for the named exporter, and a
// function that flushes and stops it. Spans are sampled when the caller's
// trace is, and always when the request starts a trace. The stdout exporter
// writes to w.
func NewProvider(exporter string, w io.Writer) (trace.TracerProvider, func(context.Context) error, error) {
	switch exporter {
	case "", ExporterNone:
		return noop.NewTracerProvider(), func(context.Context) error { return nil }, nil
	case ExporterStdout:
		exp, err := stdouttrace.New(stdouttrace.WithWriter(w))
		if err != nil {
			return nil, nil, fmt.Errorf("stdout trace exporter: %w", err)
		}
		tp := sdktrace.NewTracerProvider(
			sdktrace.WithBatcher(exp),
			sdktrace.WithResource(resource.NewSchemaless(semconv.ServiceName(ServiceName))),
		)
		return tp, tp.Shutdown, nil
	default:
		return nil, nil, fmt.Errorf("unknown trace exporter %q: want %q or %q", exporter, ExporterNone, ExporterStdout)
	}
}

// SpanContext returns p as a remote span context, or the zero SpanContext
// for the zero Parent.
func SpanContext(p tracectx.Parent) trace.SpanContext {
	traceID, err := trace.TraceIDFromHex(p.TraceID())
	if err != nil {
		return trace.SpanContext{}
	}
	spanID, err := trace.SpanIDFromHex(p.SpanID())
	if err != nil {
		return trace.SpanContext{}
	}
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.TraceFlags(p.Flags()),
		Remote:     true,
	})
}

// Parent returns sc as a traceparent, or the zero Parent if sc is invalid.
func Parent(sc trace.SpanContext) tracectx.Parent {
	if !sc.IsValid() {
		return tracectx.Parent{}
	}
	p, _ := tracectx.Parse(fmt.Sprintf("00-%s-%s-%s", sc.TraceID(), sc.SpanID(), sc.TraceFlags()))
	return p
}
