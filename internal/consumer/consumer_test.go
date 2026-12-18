package consumer_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/xeeshan16/payment-simulator/internal/consumer"
	"github.com/xeeshan16/payment-simulator/internal/id"
	"github.com/xeeshan16/payment-simulator/internal/metrics"
	"github.com/xeeshan16/payment-simulator/internal/payment"
	"github.com/xeeshan16/payment-simulator/internal/testutil"
	"github.com/xeeshan16/payment-simulator/internal/tracectx"
)

const (
	topic = "payments.events"
	dlq   = "payments.events.dlq"
)

type harness struct {
	t       *testing.T
	pool    *pgxpool.Pool
	cluster *kfake.Cluster
	prod    *kgo.Client
	reg     *metrics.Registry
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	return newHarnessWithPartitions(t, 1)
}

func newHarnessWithPartitions(t *testing.T, partitions int32) *harness {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(partitions, topic, dlq))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	prod, err := kgo.NewClient(
		kgo.SeedBrokers(cluster.ListenAddrs()...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(prod.Close)
	return &harness{t: t, pool: testutil.NewDB(t), cluster: cluster, prod: prod, reg: metrics.NewRegistry()}
}

func (h *harness) produce(values ...[]byte) {
	h.t.Helper()
	h.produceTo(0, values...)
}

func (h *harness) produceTo(partition int32, values ...[]byte) {
	h.t.Helper()
	for _, v := range values {
		rec := &kgo.Record{Topic: topic, Partition: partition, Value: v}
		if err := h.prod.ProduceSync(context.Background(), rec).FirstErr(); err != nil {
			h.t.Fatal(err)
		}
	}
}

// start runs a consumer until the test ends.
func (h *harness) start(handle consumer.Handler) {
	h.t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(h.cluster.ListenAddrs()...),
		kgo.ConsumerGroup("test-"+id.New()),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		h.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := consumer.New(cl, h.pool, handle, consumer.Config{
		Name: "notifications", DLQTopic: dlq, MaxAttempts: 3, Backoff: time.Millisecond,
		Metrics: consumer.NewMetrics(h.reg),
	}, testutil.Logger(h.t))
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := c.Run(ctx); err != nil {
			h.t.Errorf("consumer stopped: %v", err)
		}
	}()
	h.t.Cleanup(func() { cancel(); cl.Close(); <-done })
}

// waitProcessed blocks until eventID has been recorded as processed.
func (h *harness) waitProcessed(eventID string) {
	h.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var ok bool
		if err := h.pool.QueryRow(context.Background(),
			`SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = $1)`, eventID).Scan(&ok); err != nil {
			h.t.Fatal(err)
		}
		if ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	h.t.Fatalf("event %s was not processed", eventID)
}

func (h *harness) count(sql string, args ...any) int {
	h.t.Helper()
	var n int
	if err := h.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		h.t.Fatal(err)
	}
	return n
}

// metric returns the value of the notifications consumer's series of the
// named counter, as exposed at GET /metrics.
func (h *harness) metric(name string) string {
	h.t.Helper()
	var b strings.Builder
	if _, err := h.reg.WriteTo(&b); err != nil {
		h.t.Fatal(err)
	}
	prefix := name + `{consumer="notifications"} `
	for _, line := range strings.Split(b.String(), "\n") {
		if v, ok := strings.CutPrefix(line, prefix); ok {
			return v
		}
	}
	h.t.Fatalf("no %s series in:\n%s", name, b.String())
	return ""
}

func event(t *testing.T, typ string) (payment.Event, []byte) {
	t.Helper()
	ev := payment.Event{
		EventID:    id.New(),
		Type:       typ,
		OccurredAt: time.Now().UTC(),
		Payment: payment.Payment{
			ID: id.New(), FromAccount: id.New(), ToAccount: id.New(),
			Amount: 1_250, Currency: "AED", Status: payment.StatusCompleted,
		},
	}
	if typ == payment.EventPaymentRejected {
		ev.Payment.Status, ev.Payment.FailureReason = payment.StatusRejected, payment.ReasonInsufficientFunds
	}
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return ev, b
}

// The same event delivered twice (as the relay may do after a crash) must
// produce its side effects once.
func TestDuplicateDeliveryIsAppliedOnce(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	completed, completedJSON := event(t, payment.EventPaymentCompleted)
	_, rejectedJSON := event(t, payment.EventPaymentRejected)
	sentinel, sentinelJSON := event(t, payment.EventPaymentCompleted)

	h.produce(completedJSON, completedJSON, rejectedJSON, sentinelJSON)
	h.start(consumer.Notifications)
	h.waitProcessed(sentinel.EventID) // single partition: everything before it is done

	if n := h.count(`SELECT count(*) FROM notifications WHERE event_id = $1`, completed.EventID); n != 2 {
		t.Errorf("duplicate event produced %d notifications, want 2", n)
	}
	if n := h.count(`SELECT count(*) FROM notifications`); n != 5 {
		t.Errorf("total notifications = %d, want 5 (2 + 1 + 2)", n)
	}
	// Duplicates are not failures; the series exist at zero.
	if got := h.metric("paysim_consumer_retries_total"); got != "0" {
		t.Errorf("retries = %s, want 0", got)
	}
	if got := h.metric("paysim_consumer_dead_lettered_total"); got != "0" {
		t.Errorf("dead-lettered = %s, want 0", got)
	}
}

// refundEvent builds a refund event for a completed payment; a rejected
// refund carries the recipient's insufficient funds as its reason.
func refundEvent(t *testing.T, typ string, amount int64) (payment.Event, []byte) {
	t.Helper()
	ev, _ := event(t, payment.EventPaymentCompleted)
	ev.Type = typ
	ev.Refund = &payment.Refund{
		ID: id.New(), PaymentID: ev.Payment.ID, Amount: amount, Currency: ev.Payment.Currency,
		Reason: "returned goods", Status: payment.StatusCompleted,
	}
	if typ == payment.EventRefundRejected {
		ev.Refund.Status, ev.Refund.FailureReason = payment.StatusRejected, payment.ReasonInsufficientFunds
	}
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return ev, b
}

// A completed refund notifies both sides of the original payment; a rejected
// one notifies only the recipient who could not cover it. Both reference the
// original payment. A refund event without its refund is dead-lettered.
func TestRefundNotifications(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	completed, completedJSON := refundEvent(t, payment.EventRefundCompleted, 500)
	rejected, rejectedJSON := refundEvent(t, payment.EventRefundRejected, 1_250)
	malformed, _ := refundEvent(t, payment.EventRefundCompleted, 100)
	malformed.Refund = nil
	malformedJSON, err := json.Marshal(malformed)
	if err != nil {
		t.Fatal(err)
	}
	sentinel, sentinelJSON := event(t, payment.EventPaymentCompleted)

	h.produce(completedJSON, rejectedJSON, malformedJSON, sentinelJSON)
	h.start(consumer.Notifications)
	h.waitProcessed(sentinel.EventID)

	type note struct{ payment, account, message string }
	notes := func(eventID string) []note {
		t.Helper()
		rows, err := h.pool.Query(context.Background(),
			`SELECT payment_id::text, account_id::text, message FROM notifications WHERE event_id = $1 ORDER BY id`, eventID)
		if err != nil {
			t.Fatal(err)
		}
		got, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (note, error) {
			var n note
			err := row.Scan(&n.payment, &n.account, &n.message)
			return n, err
		})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	p := completed.Payment
	want := []note{
		{p.ID, p.ToAccount, "You refunded AED 5.00 to " + p.FromAccount},
		{p.ID, p.FromAccount, "You received a refund of AED 5.00 from " + p.ToAccount},
	}
	if got := notes(completed.EventID); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("completed refund notifications:\n got %v\nwant %v", got, want)
	}

	p = rejected.Payment
	want = []note{
		{p.ID, p.ToAccount, "Refund of AED 12.50 to " + p.FromAccount + " was declined: insufficient_funds"},
	}
	if got := notes(rejected.EventID); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("rejected refund notifications:\n got %v\nwant %v", got, want)
	}

	if n := h.count(`SELECT count(*) FROM processed_events WHERE event_id = $1`, malformed.EventID); n != 0 {
		t.Error("refund event without a refund was marked processed")
	}
	dl := readDLQ(t, h.cluster, 1)
	if len(dl) != 1 || string(dl[0].Value) != string(malformedJSON) {
		t.Errorf("dead-letter topic: got %d records, want the malformed refund event", len(dl))
	}
}

// authorizationEvent builds an authorization event; a rejected authorization
// carries the payer's insufficient funds as its reason and holds nothing.
func authorizationEvent(t *testing.T, typ string) (payment.Event, []byte) {
	t.Helper()
	expires := time.Date(2026, 12, 15, 9, 30, 0, 0, time.UTC)
	a := &payment.Authorization{
		ID: id.New(), FromAccount: id.New(), ToAccount: id.New(),
		Amount: 4_000, Currency: "AED", ExpiresAt: &expires,
	}
	switch typ {
	case payment.EventAuthorizationApproved:
		a.Status = payment.AuthorizationAuthorized
	case payment.EventAuthorizationRejected:
		a.Status, a.FailureReason, a.ExpiresAt = payment.AuthorizationRejected, payment.ReasonInsufficientFunds, nil
	case payment.EventAuthorizationVoided:
		a.Status = payment.AuthorizationVoided
	case payment.EventAuthorizationExpired:
		a.Status = payment.AuthorizationExpired
	}
	ev := payment.Event{EventID: id.New(), Type: typ, OccurredAt: time.Now().UTC(), Authorization: a}
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return ev, b
}

// Each authorization outcome notifies the payer and references the
// authorization, not a payment. A capture is a payment.completed event that
// notifies both sides and references the payment and its authorization. An
// authorization event without its authorization is dead-lettered.
func TestAuthorizationNotifications(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	approved, approvedJSON := authorizationEvent(t, payment.EventAuthorizationApproved)
	rejected, rejectedJSON := authorizationEvent(t, payment.EventAuthorizationRejected)
	voided, voidedJSON := authorizationEvent(t, payment.EventAuthorizationVoided)
	expired, expiredJSON := authorizationEvent(t, payment.EventAuthorizationExpired)
	malformed, _ := authorizationEvent(t, payment.EventAuthorizationApproved)
	malformed.Authorization = nil
	malformedJSON, err := json.Marshal(malformed)
	if err != nil {
		t.Fatal(err)
	}
	captured, _ := event(t, payment.EventPaymentCompleted)
	captured.Authorization = &payment.Authorization{
		ID: id.New(), FromAccount: captured.Payment.FromAccount, ToAccount: captured.Payment.ToAccount,
		Amount: captured.Payment.Amount, Currency: captured.Payment.Currency,
		Status: payment.AuthorizationCaptured, PaymentID: captured.Payment.ID,
	}
	capturedJSON, err := json.Marshal(captured)
	if err != nil {
		t.Fatal(err)
	}
	sentinel, sentinelJSON := event(t, payment.EventPaymentCompleted)

	h.produce(approvedJSON, rejectedJSON, voidedJSON, expiredJSON, malformedJSON, capturedJSON, sentinelJSON)
	h.start(consumer.Notifications)
	h.waitProcessed(sentinel.EventID)

	type note struct{ payment, authorization, account, message string }
	notes := func(eventID string) []note {
		t.Helper()
		rows, err := h.pool.Query(context.Background(),
			`SELECT coalesce(payment_id::text, ''), coalesce(authorization_id::text, ''), account_id::text, message
			 FROM notifications WHERE event_id = $1 ORDER BY id`, eventID)
		if err != nil {
			t.Fatal(err)
		}
		got, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (note, error) {
			var n note
			err := row.Scan(&n.payment, &n.authorization, &n.account, &n.message)
			return n, err
		})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	for _, tc := range []struct {
		ev      payment.Event
		message string
	}{
		{approved, "AED 40.00 is on hold for " + approved.Authorization.ToAccount + " until 2026-12-15 09:30 UTC"},
		{rejected, "Authorization of AED 40.00 to " + rejected.Authorization.ToAccount + " was declined: insufficient_funds"},
		{voided, "The hold of AED 40.00 for " + voided.Authorization.ToAccount + " was cancelled and the funds released"},
		{expired, "The hold of AED 40.00 for " + expired.Authorization.ToAccount + " expired and the funds were released"},
	} {
		a := tc.ev.Authorization
		want := []note{{"", a.ID, a.FromAccount, tc.message}}
		if got := notes(tc.ev.EventID); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s notifications:\n got %v\nwant %v", tc.ev.Type, got, want)
		}
	}

	p, a := captured.Payment, captured.Authorization
	want := []note{
		{p.ID, a.ID, p.FromAccount, "You sent AED 12.50 to " + p.ToAccount},
		{p.ID, a.ID, p.ToAccount, "You received AED 12.50 from " + p.FromAccount},
	}
	if got := notes(captured.EventID); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("capture notifications:\n got %v\nwant %v", got, want)
	}

	if n := h.count(`SELECT count(*) FROM processed_events WHERE event_id = $1`, malformed.EventID); n != 0 {
		t.Error("authorization event without an authorization was marked processed")
	}
	dl := readDLQ(t, h.cluster, 1)
	if len(dl) != 1 || string(dl[0].Value) != string(malformedJSON) {
		t.Errorf("dead-letter topic: got %d records, want the malformed authorization event", len(dl))
	}
}

// A transient failure is retried and the event is applied once; a record
// that cannot be decoded, or keeps failing, is dead-lettered without blocking
// the records behind it.
func TestRetriesAndDeadLetters(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	flaky, flakyJSON := event(t, payment.EventPaymentCompleted)
	broken, brokenJSON := event(t, payment.EventPaymentCompleted)
	sentinel, sentinelJSON := event(t, payment.EventPaymentCompleted)

	var flakyCalls atomic.Int32
	handle := func(ctx context.Context, tx pgx.Tx, ev payment.Event) error {
		switch ev.EventID {
		case flaky.EventID:
			if flakyCalls.Add(1) < 3 {
				return errors.New("downstream timeout")
			}
		case broken.EventID:
			return errors.New("permanent failure")
		}
		return consumer.Notifications(ctx, tx, ev)
	}

	h.produce([]byte(`{not json`), flakyJSON, brokenJSON, sentinelJSON)
	h.start(handle)
	h.waitProcessed(sentinel.EventID)

	if got := flakyCalls.Load(); got != 3 {
		t.Errorf("flaky handler called %d times, want 3", got)
	}
	if n := h.count(`SELECT count(*) FROM notifications WHERE event_id = $1`, flaky.EventID); n != 2 {
		t.Errorf("flaky event produced %d notifications, want 2", n)
	}
	if n := h.count(`SELECT count(*) FROM processed_events WHERE event_id = $1`, broken.EventID); n != 0 {
		t.Error("permanently failing event was marked processed")
	}

	dl := readDLQ(t, h.cluster, 2)
	if len(dl) != 2 {
		t.Fatalf("dead-letter topic has %d records, want 2", len(dl))
	}
	if string(dl[0].Value) != `{not json` || string(dl[1].Value) != string(brokenJSON) {
		t.Errorf("unexpected dead-lettered values: %q, %q", dl[0].Value, dl[1].Value)
	}
	for _, r := range dl {
		if header(r, "dlq-error") == "" || header(r, "dlq-original-topic") != topic {
			t.Errorf("dead-letter record missing diagnostic headers: %+v", r.Headers)
		}
	}

	// flaky failed twice before succeeding; broken failed MaxAttempts (3)
	// times, and only the first two were followed by a retry.
	if got := h.metric("paysim_consumer_retries_total"); got != "4" {
		t.Errorf("retries = %s, want 4", got)
	}
	if got := h.metric("paysim_consumer_dead_lettered_total"); got != "2" {
		t.Errorf("dead-lettered = %s, want 2", got)
	}
}

// An infrastructure error (here a handler dependency that is down) pauses
// only the affected partition: the record is neither dead-lettered nor
// skipped, the records behind it wait their turn, and other partitions keep
// flowing. The stuck event recovers only once an event on the other partition
// has been processed, so a consumer that blocked every partition would never
// get there.
func TestInfrastructureErrorPausesOnlyThatPartition(t *testing.T) {
	t.Parallel()
	h := newHarnessWithPartitions(t, 2)
	stuck, stuckJSON := event(t, payment.EventPaymentCompleted)
	behind, behindJSON := event(t, payment.EventPaymentCompleted)
	other, otherJSON := event(t, payment.EventPaymentCompleted)

	var otherDone atomic.Bool
	var stuckCalls atomic.Int32
	handle := func(ctx context.Context, tx pgx.Tx, ev payment.Event) error {
		switch ev.EventID {
		case stuck.EventID:
			stuckCalls.Add(1)
			if !otherDone.Load() {
				return fmt.Errorf("send email: %w", consumer.ErrUnavailable)
			}
		case other.EventID:
			defer otherDone.Store(true)
		}
		return consumer.Notifications(ctx, tx, ev)
	}

	h.produceTo(0, stuckJSON, behindJSON)
	h.produceTo(1, otherJSON)
	h.start(handle)
	h.waitProcessed(other.EventID)
	h.waitProcessed(behind.EventID)

	if got := stuckCalls.Load(); got <= 3 {
		t.Errorf("stuck handler called %d times, want more than MaxAttempts (3)", got)
	}
	if n := h.count(`SELECT count(*) FROM notifications WHERE event_id = $1`, stuck.EventID); n != 2 {
		t.Errorf("stuck event produced %d notifications, want 2", n)
	}
	if n := h.count(`SELECT count(*) FROM processed_events
		WHERE event_id = $1 AND processed_at < (SELECT processed_at FROM processed_events WHERE event_id = $2)`,
		stuck.EventID, behind.EventID); n != 1 {
		t.Error("record behind the stuck one was processed first")
	}
	// Every failed attempt of the stuck event was retried and none was
	// dead-lettered; only its last attempt succeeded.
	if got, want := h.metric("paysim_consumer_retries_total"), fmt.Sprint(stuckCalls.Load()-1); got != want {
		t.Errorf("retries = %s, want %s", got, want)
	}
	if got := h.metric("paysim_consumer_dead_lettered_total"); got != "0" {
		t.Errorf("dead-lettered = %s before the poison record, want 0", got)
	}

	// The partition has resumed, and the first thing dead-lettered is this
	// poison record, not the stuck event.
	h.produceTo(0, []byte(`{not json`))
	dl := readDLQ(t, h.cluster, 1)
	if len(dl) != 1 || string(dl[0].Value) != `{not json` {
		t.Fatalf("dead-letter topic = %d records, want only the poison record", len(dl))
	}
}

func readDLQ(t *testing.T, cluster *kfake.Cluster, want int) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cluster.ListenAddrs()...),
		kgo.ConsumeTopics(dlq),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var recs []*kgo.Record
	for len(recs) < want && ctx.Err() == nil {
		recs = append(recs, cl.PollFetches(ctx).Records()...)
	}
	return recs
}

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// The handler's context carries the trace from the record's traceparent
// header; a malformed header is ignored and the event still handled.
func TestHandlerContextCarriesTraceContext(t *testing.T) {
	t.Parallel()
	const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	for _, tc := range []struct{ name, header, want string }{
		{"valid", traceparent, traceparent},
		{"malformed", "not-a-trace", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newHarness(t)
			got := make(chan string, 1)
			h.start(func(ctx context.Context, _ pgx.Tx, _ payment.Event) error {
				got <- tracectx.FromContext(ctx).String()
				return nil
			})
			ev, value := event(t, payment.EventPaymentCompleted)
			rec := &kgo.Record{Topic: topic, Value: value, Headers: []kgo.RecordHeader{{Key: tracectx.Header, Value: []byte(tc.header)}}}
			if err := h.prod.ProduceSync(context.Background(), rec).FirstErr(); err != nil {
				t.Fatal(err)
			}
			h.waitProcessed(ev.EventID)
			if g := <-got; g != tc.want {
				t.Errorf("handler saw traceparent %q, want %q", g, tc.want)
			}
		})
	}
}
