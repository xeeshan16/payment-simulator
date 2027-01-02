// Package outbox publishes events written to the outbox table.
//
// Delivery is at-least-once: if the process dies after Kafka acknowledges a
// batch but before the transaction marking it published commits, the batch is
// sent again. Consumers deduplicate on event_id.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/xeeshan16/payment-simulator/internal/tracectx"
	"github.com/xeeshan16/payment-simulator/internal/tracing"
)

// tracerName is the instrumentation scope of the relay's producer spans.
const tracerName = "github.com/xeeshan16/payment-simulator/internal/outbox"

// Message is one record to publish.
type Message struct {
	Topic   string
	Key     string
	Value   []byte
	EventID string
	// TraceParent is the W3C trace context of the request that wrote the
	// event, or "" when there is none.
	TraceParent string
}

// Publisher sends a batch and returns only once every message is durably
// acknowledged, or returns an error.
type Publisher interface {
	Publish(ctx context.Context, msgs []Message) error
}

// Relay moves unpublished outbox rows to a Publisher.
type Relay struct {
	pool      *pgxpool.Pool
	pub       Publisher
	batchSize int
	interval  time.Duration
	log       *slog.Logger
	tracer    trace.Tracer
}

// NewRelay returns a Relay. Several relays (one per instance) can run against
// the same table: rows are claimed with FOR UPDATE SKIP LOCKED, so each batch
// is owned by exactly one relay at a time.
func NewRelay(pool *pgxpool.Pool, pub Publisher, batchSize int, interval time.Duration, log *slog.Logger) *Relay {
	if batchSize <= 0 {
		batchSize = 100
	}
	if interval <= 0 {
		interval = 200 * time.Millisecond
	}
	return &Relay{
		pool: pool, pub: pub, batchSize: batchSize, interval: interval, log: log,
		tracer: noop.NewTracerProvider().Tracer(tracerName),
	}
}

// SetTracerProvider records a producer span for every published event that
// has a trace context, with a tracer from tp. Without it the relay records no
// spans and publishes each event's stored trace context as it is. It must be
// called before the relay runs.
func (r *Relay) SetTracerProvider(tp trace.TracerProvider) {
	r.tracer = tp.Tracer(tracerName)
}

// RunOnce publishes at most one batch and returns how many rows it published.
func (r *Relay) RunOnce(ctx context.Context) (int, error) {
	published := 0
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			`SELECT id, event_id, topic, msg_key, payload::text, COALESCE(traceparent, '') FROM outbox_events
			 WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, r.batchSize)
		if err != nil {
			return fmt.Errorf("claim batch: %w", err)
		}
		var ids []int64
		var msgs []Message
		for rows.Next() {
			var rowID int64
			var m Message
			var payload string
			if err := rows.Scan(&rowID, &m.EventID, &m.Topic, &m.Key, &payload, &m.TraceParent); err != nil {
				rows.Close()
				return err
			}
			m.Value = []byte(payload)
			ids = append(ids, rowID)
			msgs = append(msgs, m)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if len(msgs) == 0 {
			return nil
		}
		spans := r.startSendSpans(ctx, msgs)
		err = r.pub.Publish(ctx, msgs)
		endSpans(spans, err)
		if err != nil {
			return fmt.Errorf("publish %d events: %w", len(msgs), err)
		}
		if _, err := tx.Exec(ctx,
			`UPDATE outbox_events SET published_at = now() WHERE id = ANY($1)`, ids,
		); err != nil {
			return fmt.Errorf("mark published: %w", err)
		}
		published = len(msgs)
		return nil
	})
	return published, err
}

// startSendSpans starts a producer span for each message with a trace
// context, parented by that context, and gives the message the span's trace
// context instead, so the consumer continues the trace from the send. A
// message without a trace context gets no span: there is no trace to add it
// to. A non-recording span keeps the stored context, so with tracing off each
// message is published with its stored trace context unchanged.
func (r *Relay) startSendSpans(ctx context.Context, msgs []Message) []trace.Span {
	var spans []trace.Span
	for i := range msgs {
		m := &msgs[i]
		p, ok := tracectx.Parse(m.TraceParent)
		if !ok {
			continue
		}
		_, span := r.tracer.Start(trace.ContextWithRemoteSpanContext(ctx, tracing.SpanContext(p)), "send "+m.Topic,
			trace.WithSpanKind(trace.SpanKindProducer),
			trace.WithAttributes(
				semconv.MessagingSystemNameKafka,
				semconv.MessagingOperationTypeSend,
				semconv.MessagingOperationName("send"),
				semconv.MessagingDestinationName(m.Topic),
				semconv.MessagingMessageID(m.EventID),
				semconv.KafkaMessageKey(m.Key),
			),
		)
		if sp := tracing.Parent(span.SpanContext()); sp != (tracectx.Parent{}) {
			m.TraceParent = sp.String()
		}
		spans = append(spans, span)
	}
	return spans
}

// endSpans ends the send spans of a batch once it is acknowledged, or marks
// them as failed with the publish error. A span covers the whole batch's
// round trip, since the batch is acknowledged as one.
func endSpans(spans []trace.Span, err error) {
	for _, span := range spans {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, "publish failed")
		}
		span.End()
	}
}

// Run publishes continuously until ctx is cancelled. It drains full batches
// back to back and sleeps only when the table is caught up or a publish fails.
func (r *Relay) Run(ctx context.Context) error {
	for {
		n, err := r.RunOnce(ctx)
		if err != nil && !errors.Is(err, context.Canceled) {
			r.log.Warn("outbox relay batch failed; will retry", "err", err)
		}
		if n == r.batchSize && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(r.interval):
		}
	}
}
