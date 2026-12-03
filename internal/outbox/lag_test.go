package outbox_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/xeeshan16/payment-simulator/internal/metrics"
	"github.com/xeeshan16/payment-simulator/internal/outbox"
	"github.com/xeeshan16/payment-simulator/internal/testutil"
)

// The lag is the age of the oldest unpublished event: zero with an empty
// outbox, the oldest waiting event's age while a backlog exists, and back to
// zero once the relay has published everything.
func TestLagMonitorReportsOldestUnpublishedEvent(t *testing.T) {
	t.Parallel()
	pool := testutil.NewDB(t)
	ctx := context.Background()
	reg := metrics.NewRegistry()
	m := outbox.NewLagMonitor(pool, reg, time.Millisecond, testutil.Logger(t))

	if lag, err := m.SampleOnce(ctx); err != nil || lag != 0 {
		t.Fatalf("empty outbox: lag=%v err=%v, want 0", lag, err)
	}

	createPayments(t, pool, 3)
	exec(t, pool, `UPDATE outbox_events SET created_at = now() - interval '30 seconds'`)
	exec(t, pool, `UPDATE outbox_events SET created_at = now() - interval '120 seconds'
		WHERE id = (SELECT min(id) FROM outbox_events)`)
	lag, err := m.SampleOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if lag < 120*time.Second || lag > 125*time.Second {
		t.Fatalf("lag = %v, want about 120s", lag)
	}
	if got := scrape(t, reg); !strings.Contains(got, "# TYPE paysim_outbox_lag_seconds gauge\npaysim_outbox_lag_seconds 12") {
		t.Fatalf("exposition does not show a lag of about 120s:\n%s", got)
	}

	// Publishing the oldest event leaves the 30-second-old ones as the lag.
	relay := outbox.NewRelay(pool, &capturingPublisher{}, 1, time.Millisecond, testutil.Logger(t))
	if n, err := relay.RunOnce(ctx); err != nil || n != 1 {
		t.Fatalf("want 1 published, got n=%d err=%v", n, err)
	}
	if lag, err := m.SampleOnce(ctx); err != nil || lag < 30*time.Second || lag > 35*time.Second {
		t.Fatalf("after publishing the oldest: lag=%v err=%v, want about 30s", lag, err)
	}

	for {
		n, err := relay.RunOnce(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}
	if lag, err := m.SampleOnce(ctx); err != nil || lag != 0 {
		t.Fatalf("after publishing everything: lag=%v err=%v, want 0", lag, err)
	}
	if got := scrape(t, reg); !strings.Contains(got, "\npaysim_outbox_lag_seconds 0\n") {
		t.Fatalf("exposition does not show zero lag:\n%s", got)
	}
}

// Run keeps the gauge current until its context is cancelled.
func TestLagMonitorRunUpdatesGauge(t *testing.T) {
	t.Parallel()
	pool := testutil.NewDB(t)
	reg := metrics.NewRegistry()
	m := outbox.NewLagMonitor(pool, reg, 10*time.Millisecond, testutil.Logger(t))
	createPayments(t, pool, 1)
	exec(t, pool, `UPDATE outbox_events SET created_at = now() - interval '1 hour'`)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx) }()
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(scrape(t, reg), "\npaysim_outbox_lag_seconds 360") {
		if time.Now().After(deadline) {
			t.Fatalf("gauge not updated after 10s:\n%s", scrape(t, reg))
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
}

func scrape(t *testing.T, reg *metrics.Registry) string {
	t.Helper()
	var b strings.Builder
	if _, err := reg.WriteTo(&b); err != nil {
		t.Fatal(err)
	}
	return b.String()
}
