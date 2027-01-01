// Package httpapi exposes the payment service over JSON/HTTP.
package httpapi

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/xeeshan16/payment-simulator/internal/metrics"
	"github.com/xeeshan16/payment-simulator/internal/payment"
	"github.com/xeeshan16/payment-simulator/internal/tracectx"
	"github.com/xeeshan16/payment-simulator/internal/tracing"
)

const maxBodyBytes = 1 << 16

// HeaderIdempotencyKey is required on POST /v1/payments,
// POST /v1/payments/{id}/refunds and POST /v1/authorizations.
const HeaderIdempotencyKey = "Idempotency-Key"

// HeaderReplayed is set to "true" when a response is replayed for a retried
// idempotency key, or for a capture or void of an authorization that the
// same call already closed.
const HeaderReplayed = "Idempotent-Replayed"

// Service is the subset of payment.Service the API needs.
type Service interface {
	OpenAccount(ctx context.Context, req payment.OpenAccountRequest) (payment.Account, error)
	GetAccount(ctx context.Context, id string) (payment.Account, error)
	ListAccountPayments(ctx context.Context, req payment.ListAccountPaymentsRequest) (payment.PaymentPage, error)
	CreatePayment(ctx context.Context, key string, req payment.CreatePaymentRequest) (payment.Payment, bool, error)
	GetPayment(ctx context.Context, id string) (payment.Payment, error)
	RefundPayment(ctx context.Context, key string, req payment.RefundPaymentRequest) (payment.Refund, bool, error)
	GetRefund(ctx context.Context, id string) (payment.Refund, error)
	AuthorizePayment(ctx context.Context, key string, req payment.AuthorizePaymentRequest) (payment.Authorization, bool, error)
	GetAuthorization(ctx context.Context, id string) (payment.Authorization, error)
	CaptureAuthorization(ctx context.Context, id string) (payment.Authorization, bool, error)
	VoidAuthorization(ctx context.Context, id string) (payment.Authorization, bool, error)
}

// Option configures the handler returned by New.
type Option func(*options)

type options struct {
	tracer trace.Tracer
}

// WithTracerProvider records a server span for every request with a tracer
// from tp. Without it the handler records no spans and forwards the caller's
// trace context as it is.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(o *options) { o.tracer = tp.Tracer(tracerName) }
}

// tracerName is the instrumentation scope of the HTTP server spans.
const tracerName = "github.com/xeeshan16/payment-simulator/internal/httpapi"

// New returns the HTTP handler. It registers the request latency histogram
// and the payments counter on reg and serves reg at GET /metrics.
func New(svc Service, log *slog.Logger, reg *metrics.Registry, opts ...Option) http.Handler {
	o := options{tracer: noop.NewTracerProvider().Tracer(tracerName)}
	for _, opt := range opts {
		opt(&o)
	}
	payments := reg.NewCounterVec(
		"paysim_payments_total",
		"Payments created through the API, by outcome status. Idempotent replays are not counted.",
		"status",
	)
	// Export every status from the first scrape, so rate() works before the
	// first rejection.
	for _, s := range []payment.Status{payment.StatusCompleted, payment.StatusRejected} {
		payments.Add(0, string(s))
	}
	h := &handler{svc: svc, log: log, payments: payments}
	mux := http.NewServeMux()
	for _, rt := range h.routes(reg) {
		mux.HandleFunc(rt.pattern, rt.serve)
	}
	return instrument(mux, reg.NewHistogramVec(
		"paysim_http_request_duration_seconds",
		"HTTP request latency by route pattern and status code.",
		metrics.DefaultLatencyBuckets,
		"route", "code",
	), o.tracer)
}

// openAPI describes every route below. It is maintained by hand; the package
// tests fail when it disagrees with the handlers.
//
//go:embed openapi.json
var openAPI []byte

type route struct {
	pattern string
	serve   http.HandlerFunc
}

// routes is every route the API serves. A ServeMux cannot list its patterns,
// so they are kept as data for the OpenAPI document to be checked against.
func (h *handler) routes(reg *metrics.Registry) []route {
	return []route{
		{"POST /v1/accounts", h.openAccount},
		{"GET /v1/accounts/{id}", h.getAccount},
		{"GET /v1/accounts/{id}/payments", h.listAccountPayments},
		{"POST /v1/payments", h.createPayment},
		{"GET /v1/payments/{id}", h.getPayment},
		{"POST /v1/payments/{id}/refunds", h.refundPayment},
		{"GET /v1/refunds/{id}", h.getRefund},
		{"POST /v1/authorizations", h.authorizePayment},
		{"GET /v1/authorizations/{id}", h.getAuthorization},
		{"POST /v1/authorizations/{id}/capture", h.closeAuthorization(h.svc.CaptureAuthorization)},
		{"POST /v1/authorizations/{id}/void", h.closeAuthorization(h.svc.VoidAuthorization)},
		{"GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		}},
		{"GET /metrics", reg.Handler().ServeHTTP},
		{"GET /openapi.json", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(openAPI)
		}},
	}
}

// unmatchedRoute labels requests no pattern matched (404s and 405s), so that
// arbitrary paths cannot create new series.
const unmatchedRoute = "unmatched"

// instrument records the latency of every request handled by mux, and a
// server span parented by the caller's trace context. The route label and
// span name are the matched pattern, such as "GET /v1/payments/{id}", never
// the raw path; ServeMux sets r.Pattern on the request it routes.
func instrument(mux *http.ServeMux, latency *metrics.HistogramVec, tracer trace.Tracer) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		method := spanMethod(r.Method)
		name := method
		if method == otherMethod {
			name = "HTTP"
		}
		ctx, span := tracer.Start(withCallerSpan(r), name,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(semconv.HTTPRequestMethodKey.String(method), semconv.URLPath(r.URL.Path)),
		)
		// Events the request writes carry the server span as their parent.
		// A non-recording span keeps the caller's context, so with tracing
		// off the caller's traceparent is forwarded unchanged.
		if p := tracing.Parent(span.SpanContext()); p != (tracectx.Parent{}) {
			ctx = tracectx.NewContext(ctx, p)
		}
		r = r.WithContext(ctx)
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		mux.ServeHTTP(rec, r)
		route := r.Pattern
		if route == "" {
			route = unmatchedRoute
		} else {
			span.SetName(route)
			span.SetAttributes(semconv.HTTPRoute(route))
		}
		span.SetAttributes(semconv.HTTPResponseStatusCode(rec.status))
		if rec.status >= http.StatusInternalServerError {
			span.SetStatus(codes.Error, http.StatusText(rec.status))
		}
		span.End()
		latency.Observe(time.Since(start).Seconds(), route, strconv.Itoa(rec.status))
	})
}

// withCallerSpan returns r's context carrying the caller's W3C trace context
// as the remote parent span. A malformed header, or more than one, is
// ignored.
func withCallerSpan(r *http.Request) context.Context {
	values := r.Header.Values(tracectx.Header)
	if len(values) != 1 {
		return r.Context()
	}
	p, ok := tracectx.Parse(values[0])
	if !ok {
		return r.Context()
	}
	return trace.ContextWithRemoteSpanContext(r.Context(), tracing.SpanContext(p))
}

// otherMethod stands for any method that is not a standard HTTP method.
const otherMethod = "_OTHER"

// spanMethod returns the request method for span names and attributes, or
// otherMethod for a non-standard one, so that clients cannot create arbitrary
// span names.
func spanMethod(m string) string {
	switch m {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodOptions, http.MethodConnect, http.MethodTrace:
		return m
	}
	return otherMethod
}

// statusRecorder captures the status code written by a handler.
type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (s *statusRecorder) WriteHeader(code int) {
	if !s.wroteHeader {
		s.status, s.wroteHeader = code, true
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(p []byte) (int, error) {
	s.wroteHeader = true
	return s.ResponseWriter.Write(p)
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

type handler struct {
	svc      Service
	log      *slog.Logger
	payments *metrics.CounterVec
}

func (h *handler) openAccount(w http.ResponseWriter, r *http.Request) {
	var req payment.OpenAccountRequest
	if !decode(w, r, &req) {
		return
	}
	acc, err := h.svc.OpenAccount(r.Context(), req)
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, acc)
}

func (h *handler) getAccount(w http.ResponseWriter, r *http.Request) {
	acc, err := h.svc.GetAccount(r.Context(), r.PathValue("id"))
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, acc)
}

// listAccountPayments serves one page of an account's payments. limit is
// optional; cursor is the next_cursor of the previous page.
func (h *handler) listAccountPayments(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	req := payment.ListAccountPaymentsRequest{AccountID: r.PathValue("id"), Cursor: q.Get("cursor")}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			h.fail(w, &payment.ValidationError{Msg: fmt.Sprintf("limit must be between 1 and %d", payment.MaxPageSize)})
			return
		}
		req.Limit = n
	}
	page, err := h.svc.ListAccountPayments(r.Context(), req)
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (h *handler) createPayment(w http.ResponseWriter, r *http.Request) {
	var req payment.CreatePaymentRequest
	if !decode(w, r, &req) {
		return
	}
	p, replayed, err := h.svc.CreatePayment(r.Context(), r.Header.Get(HeaderIdempotencyKey), req)
	if err != nil {
		h.fail(w, err)
		return
	}
	status := http.StatusCreated
	if replayed {
		w.Header().Set(HeaderReplayed, "true")
		status = http.StatusOK
	} else {
		h.payments.Inc(string(p.Status))
	}
	writeJSON(w, status, p)
}

func (h *handler) getPayment(w http.ResponseWriter, r *http.Request) {
	p, err := h.svc.GetPayment(r.Context(), r.PathValue("id"))
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

// refundBody is the body of POST /v1/payments/{id}/refunds. The payment id
// comes from the path, so it is not accepted in the body.
type refundBody struct {
	Amount int64  `json:"amount"`
	Reason string `json:"reason"`
}

func (h *handler) refundPayment(w http.ResponseWriter, r *http.Request) {
	var body refundBody
	if !decode(w, r, &body) {
		return
	}
	req := payment.RefundPaymentRequest{PaymentID: r.PathValue("id"), Amount: body.Amount, Reason: body.Reason}
	ref, replayed, err := h.svc.RefundPayment(r.Context(), r.Header.Get(HeaderIdempotencyKey), req)
	if err != nil {
		h.fail(w, err)
		return
	}
	status := http.StatusCreated
	if replayed {
		w.Header().Set(HeaderReplayed, "true")
		status = http.StatusOK
	}
	writeJSON(w, status, ref)
}

func (h *handler) getRefund(w http.ResponseWriter, r *http.Request) {
	ref, err := h.svc.GetRefund(r.Context(), r.PathValue("id"))
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ref)
}

func (h *handler) authorizePayment(w http.ResponseWriter, r *http.Request) {
	var req payment.AuthorizePaymentRequest
	if !decode(w, r, &req) {
		return
	}
	a, replayed, err := h.svc.AuthorizePayment(r.Context(), r.Header.Get(HeaderIdempotencyKey), req)
	if err != nil {
		h.fail(w, err)
		return
	}
	status := http.StatusCreated
	if replayed {
		w.Header().Set(HeaderReplayed, "true")
		status = http.StatusOK
	}
	writeJSON(w, status, a)
}

func (h *handler) getAuthorization(w http.ResponseWriter, r *http.Request) {
	a, err := h.svc.GetAuthorization(r.Context(), r.PathValue("id"))
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, a)
}

// closeAuthorization serves capture and void. Both take no body and no
// idempotency key: the authorization's state makes them idempotent (ADR 8),
// so repeating the call that closed it returns the closed authorization
// with the replayed header.
func (h *handler) closeAuthorization(op func(context.Context, string) (payment.Authorization, bool, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		a, replayed, err := op(r.Context(), r.PathValue("id"))
		if err != nil {
			h.fail(w, err)
			return
		}
		if replayed {
			w.Header().Set(HeaderReplayed, "true")
		}
		writeJSON(w, http.StatusOK, a)
	}
}

type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (h *handler) fail(w http.ResponseWriter, err error) {
	var ve *payment.ValidationError
	switch {
	case errors.As(err, &ve):
		writeJSON(w, http.StatusBadRequest, apiError{"invalid_request", ve.Msg})
	case errors.Is(err, payment.ErrNotFound):
		writeJSON(w, http.StatusNotFound, apiError{"not_found", err.Error()})
	case errors.Is(err, payment.ErrCurrencyMismatch):
		writeJSON(w, http.StatusUnprocessableEntity, apiError{"currency_mismatch", err.Error()})
	case errors.Is(err, payment.ErrIdempotencyKeyReused):
		writeJSON(w, http.StatusUnprocessableEntity, apiError{"idempotency_key_reused", err.Error()})
	case errors.Is(err, payment.ErrPaymentNotRefundable):
		writeJSON(w, http.StatusUnprocessableEntity, apiError{"payment_not_refundable", err.Error()})
	case errors.Is(err, payment.ErrRefundExceedsPayment):
		writeJSON(w, http.StatusUnprocessableEntity, apiError{"refund_exceeds_payment", err.Error()})
	case errors.Is(err, payment.ErrAuthorizationNotOpen):
		writeJSON(w, http.StatusUnprocessableEntity, apiError{"authorization_not_open", err.Error()})
	case errors.Is(err, payment.ErrAuthorizationExpired):
		writeJSON(w, http.StatusUnprocessableEntity, apiError{"authorization_expired", err.Error()})
	case errors.Is(err, payment.ErrIdempotencyKeyInProgress):
		writeJSON(w, http.StatusConflict, apiError{"idempotency_key_in_progress", err.Error()})
	default:
		h.log.Error("request failed", "err", err)
		writeJSON(w, http.StatusInternalServerError, apiError{"internal", "internal error"})
	}
}

func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeJSON(w, http.StatusBadRequest, apiError{"invalid_json", err.Error()})
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
