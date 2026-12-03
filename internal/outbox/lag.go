package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/xeeshan16/payment-simulator/internal/metrics"
)

// LagMonitor samples the outbox lag, the age of the oldest unpublished event,
// into a gauge. Zero means nothing is waiting. A lag that keeps growing means
// the relay is not keeping up or cannot reach Kafka; events are still safe in
// Postgres, but consumers see them late.
type LagMonitor struct {
	pool     *pgxpool.Pool
	gauge    *metrics.Gauge
	interval time.Duration
	log      *slog.Logger
}

// NewLagMonitor registers paysim_outbox_lag_seconds on reg and returns a
// monitor that refreshes it every interval.
func NewLagMonitor(pool *pgxpool.Pool, reg *metrics.Registry, interval time.Duration, log *slog.Logger) *LagMonitor {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	gauge := reg.NewGauge("paysim_outbox_lag_seconds",
		"Age in seconds of the oldest unpublished outbox event; 0 when none are waiting.")
	return &LagMonitor{pool: pool, gauge: gauge, interval: interval, log: log}
}

// SampleOnce measures the lag, sets the gauge and returns the value.
//
// The oldest event is taken in id order, the order the relay publishes in,
// which uses the partial index on unpublished rows instead of scanning a
// backlog. The age uses the database clock, the same clock that set
// created_at. Plain reads are not blocked by the relay's FOR UPDATE SKIP
// LOCKED claims, and rows claimed but not yet committed as published still
// count as lag.
func (m *LagMonitor) SampleOnce(ctx context.Context) (time.Duration, error) {
	var seconds float64
	err := m.pool.QueryRow(ctx,
		`SELECT COALESCE((
			SELECT EXTRACT(EPOCH FROM now() - created_at)::float8 FROM outbox_events
			WHERE published_at IS NULL ORDER BY id LIMIT 1), 0)`).Scan(&seconds)
	if err != nil {
		return 0, fmt.Errorf("measure outbox lag: %w", err)
	}
	// An event committed after this transaction's now() can look slightly
	// younger than zero.
	seconds = max(seconds, 0)
	m.gauge.Set(seconds)
	return time.Duration(seconds * float64(time.Second)), nil
}

// Run samples until ctx is cancelled. A failed sample is logged and leaves
// the previous value in place until the next one succeeds.
func (m *LagMonitor) Run(ctx context.Context) error {
	for {
		if _, err := m.SampleOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
			m.log.Warn("outbox lag sample failed; will retry", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(m.interval):
		}
	}
}
