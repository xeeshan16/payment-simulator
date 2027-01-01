package tracing_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/trace"

	"github.com/xeeshan16/payment-simulator/internal/tracectx"
	"github.com/xeeshan16/payment-simulator/internal/tracing"
)

const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func TestSpanContextRoundTrip(t *testing.T) {
	t.Parallel()
	for _, in := range []string{traceparent, strings.TrimSuffix(traceparent, "01") + "00"} {
		p, ok := tracectx.Parse(in)
		if !ok {
			t.Fatalf("Parse(%q) failed", in)
		}
		sc := tracing.SpanContext(p)
		if !sc.IsValid() || !sc.IsRemote() {
			t.Fatalf("SpanContext(%q) = %+v, want a valid remote span context", in, sc)
		}
		if sc.TraceID().String() != p.TraceID() || sc.SpanID().String() != p.SpanID() {
			t.Errorf("SpanContext(%q) ids = %s/%s", in, sc.TraceID(), sc.SpanID())
		}
		if sc.IsSampled() != strings.HasSuffix(in, "01") {
			t.Errorf("SpanContext(%q).IsSampled() = %v", in, sc.IsSampled())
		}
		if got := tracing.Parent(sc); got != p {
			t.Errorf("Parent(SpanContext(%q)) = %q", in, got)
		}
	}
}

func TestZeroValues(t *testing.T) {
	t.Parallel()
	if sc := tracing.SpanContext(tracectx.Parent{}); sc.IsValid() {
		t.Errorf("SpanContext of the zero Parent is valid: %+v", sc)
	}
	if p := tracing.Parent(trace.SpanContext{}); p != (tracectx.Parent{}) {
		t.Errorf("Parent of the zero SpanContext = %q", p)
	}
}

func TestNewProviderNone(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"", tracing.ExporterNone} {
		tp, shutdown, err := tracing.NewProvider(name, nil)
		if err != nil {
			t.Fatalf("NewProvider(%q): %v", name, err)
		}
		_, span := tp.Tracer("test").Start(context.Background(), "op")
		if span.IsRecording() {
			t.Errorf("NewProvider(%q) records spans", name)
		}
		span.End()
		if err := shutdown(context.Background()); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	}
}

// The stdout exporter writes every finished span as JSON when the provider
// shuts down, with the service name and the span's parent.
func TestNewProviderStdout(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	tp, shutdown, err := tracing.NewProvider(tracing.ExporterStdout, &out)
	if err != nil {
		t.Fatal(err)
	}
	p, _ := tracectx.Parse(traceparent)
	ctx := trace.ContextWithRemoteSpanContext(context.Background(), tracing.SpanContext(p))
	_, span := tp.Tracer("test").Start(ctx, "op")
	if !span.IsRecording() {
		t.Fatal("span from a sampled parent is not recording")
	}
	span.End()
	if err := shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	var got struct {
		Name        string
		SpanContext struct{ TraceID string }
		Parent      struct{ SpanID string }
		Resource    map[string]any
	}
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("decoding %q: %v", out.String(), err)
	}
	if got.Name != "op" || got.SpanContext.TraceID != p.TraceID() || got.Parent.SpanID != p.SpanID() {
		t.Errorf("exported span %+v, want op in trace %s under span %s", got, p.TraceID(), p.SpanID())
	}
	if service := got.Resource["service.name"]; service != tracing.ServiceName {
		t.Errorf("service.name = %v, want %q", service, tracing.ServiceName)
	}
}

func TestNewProviderUnknown(t *testing.T) {
	t.Parallel()
	if _, _, err := tracing.NewProvider("zipkin", nil); err == nil {
		t.Fatal("unknown exporter accepted")
	}
}
