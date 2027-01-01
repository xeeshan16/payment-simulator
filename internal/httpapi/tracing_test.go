package httpapi_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/xeeshan16/payment-simulator/internal/httpapi"
	"github.com/xeeshan16/payment-simulator/internal/metrics"
	"github.com/xeeshan16/payment-simulator/internal/payment"
	"github.com/xeeshan16/payment-simulator/internal/testutil"
	"github.com/xeeshan16/payment-simulator/internal/tracectx"
)

// serveTraced serves one request with spans recorded in memory, and returns
// the response status and the one span the request produced.
func serveTraced(t *testing.T, svc httpapi.Service, method, target string, header http.Header, body string) (int, tracetest.SpanStub) {
	t.Helper()
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	t.Cleanup(func() { _ = tp.Shutdown(t.Context()) })
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	for name, values := range header {
		for _, v := range values {
			req.Header.Add(name, v)
		}
	}
	rec := httptest.NewRecorder()
	httpapi.New(svc, testutil.Logger(t), metrics.NewRegistry(), httpapi.WithTracerProvider(tp)).ServeHTTP(rec, req)
	spans := exp.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("%s %s: recorded %d spans, want 1", method, target, len(spans))
	}
	return rec.Code, spans[0]
}

func attrs(s tracetest.SpanStub) map[attribute.Key]attribute.Value {
	m := make(map[attribute.Key]attribute.Value, len(s.Attributes))
	for _, kv := range s.Attributes {
		m[kv.Key] = kv.Value
	}
	return m
}

// A request with a traceparent gets a server span in the caller's trace,
// named by its route, and the events it writes are parented by that span
// rather than by the caller.
func TestServerSpanContinuesTheCallersTrace(t *testing.T) {
	t.Parallel()
	const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	svc := &fakeService{}
	header := withKey("k")
	header.Set(tracectx.Header, traceparent)
	code, span := serveTraced(t, svc, "POST", "/v1/payments", header, paymentBody)
	if code != http.StatusCreated {
		t.Fatalf("status %d", code)
	}
	if span.Name != "POST /v1/payments" || span.SpanKind != trace.SpanKindServer {
		t.Errorf("span %q of kind %v, want server span POST /v1/payments", span.Name, span.SpanKind)
	}
	if got := span.SpanContext.TraceID().String(); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Errorf("trace id %s, want the caller's", got)
	}
	if !span.Parent.IsRemote() || span.Parent.SpanID().String() != "00f067aa0ba902b7" {
		t.Errorf("parent %+v, want the caller's span", span.Parent)
	}
	a := attrs(span)
	if a["http.request.method"].AsString() != "POST" || a["http.route"].AsString() != "POST /v1/payments" ||
		a["http.response.status_code"].AsInt64() != http.StatusCreated || a["url.path"].AsString() != "/v1/payments" {
		t.Errorf("attributes %v", span.Attributes)
	}
	if span.Status.Code != codes.Unset {
		t.Errorf("status %v, want unset", span.Status)
	}
	calls := svc.recorded()
	want := "00-4bf92f3577b34da6a3ce929d0e0e4736-" + span.SpanContext.SpanID().String() + "-01"
	if len(calls) != 1 || calls[0].traceparent != want {
		t.Errorf("service calls %+v, want traceparent %s", calls, want)
	}
}

// Without a usable traceparent the server span starts a new trace, and the
// request's events carry it.
func TestServerSpanStartsATrace(t *testing.T) {
	t.Parallel()
	for name, values := range map[string][]string{
		"missing":   nil,
		"malformed": {"not-a-trace"},
		"repeated":  {"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			svc := &fakeService{}
			header := withKey("k")
			for _, v := range values {
				header.Add(tracectx.Header, v)
			}
			_, span := serveTraced(t, svc, "POST", "/v1/payments", header, paymentBody)
			if span.Parent.IsValid() {
				t.Errorf("span has parent %+v, want a root span", span.Parent)
			}
			calls := svc.recorded()
			want := "00-" + span.SpanContext.TraceID().String() + "-" + span.SpanContext.SpanID().String() + "-01"
			if len(calls) != 1 || calls[0].traceparent != want {
				t.Errorf("service calls %+v, want traceparent %s", calls, want)
			}
		})
	}
}

// Requests no pattern matched are named by method alone, and a method
// outside the standard set is not used as a span name.
func TestServerSpanNameForUnmatchedRequests(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ method, target, name string }{
		{"GET", "/no/such/path", "GET"},
		{"BREW", "/v1/payments", "HTTP"},
	} {
		code, span := serveTraced(t, &fakeService{}, tc.method, tc.target, nil, "")
		if span.Name != tc.name {
			t.Errorf("%s %s: span name %q, want %q", tc.method, tc.target, span.Name, tc.name)
		}
		a := attrs(span)
		if _, ok := a["http.route"]; ok {
			t.Errorf("%s %s: unmatched request has http.route %v", tc.method, tc.target, a["http.route"])
		}
		if a["http.response.status_code"].AsInt64() != int64(code) {
			t.Errorf("%s %s: status attribute %v, response %d", tc.method, tc.target, a["http.response.status_code"], code)
		}
	}
}

// A server error marks the span as failed; a client error does not.
func TestServerSpanStatus(t *testing.T) {
	t.Parallel()
	code, span := serveTraced(t, &fakeService{err: errors.New("database down")}, "GET", "/v1/payments/"+paymentID, nil, "")
	if code != http.StatusInternalServerError || span.Status.Code != codes.Error {
		t.Errorf("status %d, span status %v; want 500 and an error span", code, span.Status)
	}
	code, span = serveTraced(t, &fakeService{err: &payment.ValidationError{Msg: "amount must be positive"}}, "POST", "/v1/payments", withKey("k"), paymentBody)
	if code != http.StatusBadRequest || span.Status.Code != codes.Unset {
		t.Errorf("status %d, span status %v; want 400 and an unset span status", code, span.Status)
	}
}
