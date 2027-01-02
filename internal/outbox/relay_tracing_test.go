package outbox_test

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/xeeshan16/payment-simulator/internal/kafka"
	"github.com/xeeshan16/payment-simulator/internal/outbox"
	"github.com/xeeshan16/payment-simulator/internal/payment"
	"github.com/xeeshan16/payment-simulator/internal/testutil"
	"github.com/xeeshan16/payment-simulator/internal/tracectx"
)

const (
	callerTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	callerSpanID  = "00f067aa0ba902b7"
	callerParent  = "00-" + callerTraceID + "-" + callerSpanID + "-01"
)

// recordSpans returns a tracer provider that keeps finished spans in memory.
func recordSpans(t *testing.T) (*sdktrace.TracerProvider, *tracetest.InMemoryExporter) {
	t.Helper()
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return tp, exp
}

// createTracedPayments writes one traced and one untraced payment, and returns
// their ids.
func createTracedPayments(t *testing.T, svc *payment.Service) (traced, untraced string) {
	t.Helper()
	ctx := context.Background()
	parent, ok := tracectx.Parse(callerParent)
	if !ok {
		t.Fatal("traceparent did not parse")
	}
	alice, _ := svc.OpenAccount(ctx, payment.OpenAccountRequest{Owner: "alice", Currency: "AED", OpeningBalance: 100})
	bob, _ := svc.OpenAccount(ctx, payment.OpenAccountRequest{Owner: "bob", Currency: "AED"})
	req := payment.CreatePaymentRequest{FromAccount: alice.ID, ToAccount: bob.ID, Amount: 10, Currency: "AED"}
	p, _, err := svc.CreatePayment(tracectx.NewContext(ctx, parent), "traced", req)
	if err != nil {
		t.Fatal(err)
	}
	q, _, err := svc.CreatePayment(ctx, "untraced", req)
	if err != nil {
		t.Fatal(err)
	}
	return p.ID, q.ID
}

func header(rec *kgo.Record, key string) []string {
	var got []string
	for _, h := range rec.Headers {
		if h.Key == key {
			got = append(got, string(h.Value))
		}
	}
	return got
}

// A traced event is published under a producer span parented by its stored
// trace context, and the record's traceparent names that span, so the
// consumer continues from the send. An untraced event gets neither.
func TestPublishSpanContinuesTheEventsTrace(t *testing.T) {
	t.Parallel()
	pool := testutil.NewDB(t)
	ctx := context.Background()
	svc := payment.NewService(pool, topic)
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	producer, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	traced, untraced := createTracedPayments(t, svc)

	tp, exp := recordSpans(t)
	r := outbox.NewRelay(pool, kafka.Publisher{Client: producer}, 10, time.Millisecond, testutil.Logger(t))
	r.SetTracerProvider(tp)
	if n, err := r.RunOnce(ctx); err != nil || n != 2 {
		t.Fatalf("want 2 published, got n=%d err=%v", n, err)
	}

	spans := exp.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("recorded %d spans, want 1 for the traced event", len(spans))
	}
	span := spans[0]
	if span.Name != "send "+topic || span.SpanKind != trace.SpanKindProducer {
		t.Errorf("span %q of kind %v, want producer span %q", span.Name, span.SpanKind, "send "+topic)
	}
	if got := span.SpanContext.TraceID().String(); got != callerTraceID {
		t.Errorf("trace id %s, want the event's %s", got, callerTraceID)
	}
	if !span.Parent.IsRemote() || span.Parent.SpanID().String() != callerSpanID {
		t.Errorf("parent %+v, want the event's stored span %s", span.Parent, callerSpanID)
	}
	if span.Status.Code != codes.Unset {
		t.Errorf("status %v, want unset", span.Status)
	}

	recs := consumeAll(t, cluster, topic, 2)
	if len(recs) != 2 {
		t.Fatalf("got %d records, want 2", len(recs))
	}
	for _, rec := range recs {
		got := header(rec, tracectx.Header)
		switch string(rec.Key) {
		case untraced:
			if len(got) != 0 {
				t.Errorf("untraced event has traceparent headers %q", got)
			}
		case traced:
			want := "00-" + callerTraceID + "-" + span.SpanContext.SpanID().String() + "-01"
			if len(got) != 1 || got[0] != want {
				t.Errorf("traced event has traceparent headers %q, want one %q naming the send span", got, want)
			}
			a := map[attribute.Key]attribute.Value{}
			for _, kv := range span.Attributes {
				a[kv.Key] = kv.Value
			}
			eventID := header(rec, kafka.HeaderEventID)
			if a["messaging.system.name"].AsString() != "kafka" || a["messaging.operation.type"].AsString() != "send" ||
				a["messaging.operation.name"].AsString() != "send" || a["messaging.destination.name"].AsString() != topic ||
				len(eventID) != 1 || a["messaging.message.id"].AsString() != eventID[0] ||
				a["kafka.message.key"].AsString() != traced {
				t.Errorf("attributes %v, want the event's topic, id %v and key %s", span.Attributes, eventID, traced)
			}
		default:
			t.Errorf("unexpected record key %q", rec.Key)
		}
	}
}

// A failed publish ends the batch's send spans as errors, and the retry
// sends the event under a new span in the same trace.
func TestFailedPublishMarksTheSendSpan(t *testing.T) {
	t.Parallel()
	pool := testutil.NewDB(t)
	ctx := context.Background()
	createTracedPayments(t, payment.NewService(pool, topic))

	tp, exp := recordSpans(t)
	down := outbox.NewRelay(pool, failingPublisher{}, 10, time.Millisecond, testutil.Logger(t))
	down.SetTracerProvider(tp)
	if n, err := down.RunOnce(ctx); err == nil || n != 0 {
		t.Fatalf("want error and 0 published, got n=%d err=%v", n, err)
	}
	spans := exp.GetSpans()
	if len(spans) != 1 || spans[0].Status.Code != codes.Error || len(spans[0].Events) != 1 || spans[0].Events[0].Name != "exception" {
		t.Fatalf("spans %+v, want one error span with the recorded error", spans)
	}
	failed := spans[0].SpanContext

	pub := &capturingPublisher{}
	up := outbox.NewRelay(pool, pub, 10, time.Millisecond, testutil.Logger(t))
	up.SetTracerProvider(tp)
	if n, err := up.RunOnce(ctx); err != nil || n != 2 {
		t.Fatalf("want 2 published, got n=%d err=%v", n, err)
	}
	spans = exp.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("recorded %d spans, want the failed one and the retry", len(spans))
	}
	retry := spans[1]
	if retry.Status.Code != codes.Unset || retry.SpanContext.TraceID() != failed.TraceID() ||
		retry.SpanContext.SpanID() == failed.SpanID() || retry.Parent.SpanID().String() != callerSpanID {
		t.Errorf("retry span %+v, want a new successful span under the event's stored parent", retry)
	}
	var headers []string
	for _, m := range pub.got {
		if m.TraceParent != "" {
			headers = append(headers, m.TraceParent)
		}
	}
	want := "00-" + callerTraceID + "-" + retry.SpanContext.SpanID().String() + "-01"
	if len(headers) != 1 || headers[0] != want {
		t.Errorf("published trace contexts %q, want one %q naming the retry span", headers, want)
	}
}
