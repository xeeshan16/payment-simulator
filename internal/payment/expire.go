package payment

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
)

// HoldExpirer releases holds that are still open past their expiry (ADR 8).
// An expired hold is returned to the payer in a release journal, exactly like
// a void, and the authorization is closed as expired with an
// authorization.expired event. Capture already refuses an expired hold on its
// own; the expirer is what gives the payer the money back.
type HoldExpirer struct {
	svc       *Service
	batchSize int
	interval  time.Duration
	log       *slog.Logger
}

// NewHoldExpirer returns a HoldExpirer that releases at most batchSize holds
// per pass, checking every interval.
func NewHoldExpirer(svc *Service, batchSize int, interval time.Duration, log *slog.Logger) *HoldExpirer {
	if batchSize <= 0 {
		batchSize = 100
	}
	if interval <= 0 {
		interval = time.Minute
	}
	return &HoldExpirer{svc: svc, batchSize: batchSize, interval: interval, log: log}
}

// ExpireOnce releases at most one batch of expired holds, oldest expiry
// first, and returns how many it released.
//
// Each hold is released in a transaction of its own that takes the same
// locks as a void, in the same order: the authorization, then the payer, then
// the holding account. Releasing a batch in one transaction would lock
// several payers in expiry order rather than id order, which could deadlock
// against transfers. A hold that was captured or voided after it was picked
// is seen as closed once its row lock is taken, and is left alone.
func (e *HoldExpirer) ExpireOnce(ctx context.Context) (int, error) {
	rows, err := e.svc.pool.Query(ctx,
		`SELECT id FROM authorizations
		 WHERE status = 'authorized' AND expires_at <= now()
		 ORDER BY expires_at, id LIMIT $1`, e.batchSize)
	if err != nil {
		return 0, fmt.Errorf("find expired holds: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, fmt.Errorf("find expired holds: %w", err)
	}
	n := 0
	for _, authorizationID := range ids {
		released, err := e.svc.expireHold(ctx, authorizationID)
		if err != nil {
			return n, err
		}
		if released {
			n++
		}
	}
	return n, nil
}

// Run expires holds until ctx is cancelled. It releases full batches back to
// back and sleeps only when no expired holds are left or a pass fails.
func (e *HoldExpirer) Run(ctx context.Context) error {
	for {
		n, err := e.ExpireOnce(ctx)
		if err != nil && !errors.Is(err, context.Canceled) {
			e.log.Warn("hold expiry failed; will retry", "err", err)
		}
		if n > 0 {
			e.log.Info("released expired holds", "holds", n)
		}
		if n == e.batchSize && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(e.interval):
		}
	}
}

// expireHold releases one hold if it is still open, and reports whether it
// did. Its expiry never changes once set, so a hold picked as expired is
// still expired here.
func (s *Service) expireHold(ctx context.Context, authorizationID string) (released bool, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		a, err := lockAuthorization(ctx, tx, authorizationID)
		if err != nil {
			return err
		}
		if a.Status != AuthorizationAuthorized {
			return nil
		}
		if _, err := s.release(ctx, tx, a, AuthorizationExpired); err != nil {
			return fmt.Errorf("expire authorization %s: %w", a.ID, err)
		}
		released = true
		return nil
	})
	return released, err
}
