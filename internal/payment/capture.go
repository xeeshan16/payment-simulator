package payment

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/xeeshan16/payment-simulator/internal/id"
)

// CaptureAuthorization completes a held payment: the full held amount moves
// from the holding account to the payee, recorded as a completed payment
// whose journal id is the payment id (ADR 8). The authorization's hold
// journal is never changed.
//
// Capture is idempotent by state rather than by key: capturing a captured
// authorization returns it unchanged with replayed set, so a retry can never
// pay twice. Capturing a rejected or voided authorization returns
// ErrAuthorizationNotOpen, and capturing a hold past its expiry returns
// ErrAuthorizationExpired. Neither changes anything.
//
// The authorization row is locked first, so a capture and a void of the same
// hold are decided one at a time. The payee is locked next and the holding
// account last, keeping customer locks ahead of system account locks.
func (s *Service) CaptureAuthorization(ctx context.Context, authorizationID string) (a Authorization, replayed bool, err error) {
	if !id.Valid(authorizationID) {
		return Authorization{}, false, ErrNotFound
	}
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		a, err = lockAuthorization(ctx, tx, authorizationID)
		if err != nil {
			return err
		}
		switch a.Status {
		case AuthorizationCaptured:
			replayed = true
			return nil
		case AuthorizationAuthorized:
		default:
			return fmt.Errorf("%w: authorization %s is %s", ErrAuthorizationNotOpen, a.ID, a.Status)
		}
		var expired bool
		if err := tx.QueryRow(ctx,
			`SELECT expires_at <= now() FROM authorizations WHERE id = $1`, a.ID,
		).Scan(&expired); err != nil {
			return fmt.Errorf("check expiry: %w", err)
		}
		if expired {
			return fmt.Errorf("%w: authorization %s", ErrAuthorizationExpired, a.ID)
		}
		a, err = s.capture(ctx, tx, a)
		return err
	})
	if err != nil {
		return Authorization{}, false, err
	}
	return a, replayed, nil
}

func (s *Service) capture(ctx context.Context, tx pgx.Tx, a Authorization) (Authorization, error) {
	if _, err := tx.Exec(ctx, `SELECT 1 FROM accounts WHERE id = $1 FOR UPDATE`, a.ToAccount); err != nil {
		return Authorization{}, fmt.Errorf("lock payee: %w", err)
	}
	holdingID, err := lockHoldingAccount(ctx, tx, a.Currency)
	if err != nil {
		return Authorization{}, err
	}
	if _, err := tx.Exec(ctx,
		`UPDATE accounts SET balance = balance - $2 WHERE id = $1`, holdingID, a.Amount,
	); err != nil {
		return Authorization{}, fmt.Errorf("debit holding account: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE accounts SET balance = balance + $2 WHERE id = $1`, a.ToAccount, a.Amount,
	); err != nil {
		return Authorization{}, fmt.Errorf("credit: %w", err)
	}

	// The payment is between the two customers, as if it had been made
	// directly, so it lists on both accounts and can be refunded like any
	// other completed payment.
	p := Payment{
		ID:          id.New(),
		FromAccount: a.FromAccount,
		ToAccount:   a.ToAccount,
		Amount:      a.Amount,
		Currency:    a.Currency,
		Reference:   a.Reference,
		Status:      StatusCompleted,
	}
	if err := tx.QueryRow(ctx,
		`INSERT INTO payments (id, from_account, to_account, amount, currency, reference, status)
		 VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING created_at`,
		p.ID, p.FromAccount, p.ToAccount, p.Amount, p.Currency, p.Reference, string(p.Status),
	).Scan(&p.CreatedAt); err != nil {
		return Authorization{}, fmt.Errorf("insert payment: %w", err)
	}
	if err := insertJournal(ctx, tx, p.ID, holdingID, a.ToAccount, a.Amount); err != nil {
		return Authorization{}, err
	}

	if err := tx.QueryRow(ctx,
		`UPDATE authorizations SET status = 'captured', payment_id = $2, closed_at = now()
		 WHERE id = $1 RETURNING closed_at`, a.ID, p.ID,
	).Scan(&a.ClosedAt); err != nil {
		return Authorization{}, fmt.Errorf("close authorization: %w", err)
	}
	a.Status = AuthorizationCaptured
	a.PaymentID = p.ID

	if err := s.enqueueCapture(ctx, tx, p, a); err != nil {
		return Authorization{}, err
	}
	return a, nil
}

// enqueueCapture publishes a capture as the payment.completed event of the
// payment it created, keyed by the payment id like any payment event, so
// consumers see the payment before its refunds. The captured authorization
// rides along so consumers can tell a capture from a direct payment.
func (s *Service) enqueueCapture(ctx context.Context, tx pgx.Tx, p Payment, a Authorization) error {
	ev := Event{EventID: id.New(), Type: EventPaymentCompleted, OccurredAt: p.CreatedAt, Payment: p, Authorization: &a}
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO outbox_events (event_id, topic, msg_key, payload) VALUES ($1, $2, $3, $4)`,
		ev.EventID, s.topic, p.ID, payload)
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}

// VoidAuthorization releases a hold: the full held amount moves from the
// holding account back to the payer in a release journal of its own, and
// the authorization is closed as voided (ADR 8).
//
// Like capture, void is idempotent by state: voiding a voided authorization
// returns it unchanged with replayed set. Voiding a rejected or captured
// authorization returns ErrAuthorizationNotOpen, as does voiding one the
// HoldExpirer has already released. A hold past its expiry that is still
// open can be voided: releasing it early is what the expiry would do anyway.
//
// Locks are taken in the same order as a capture: the authorization, then
// the payer, then the holding account.
func (s *Service) VoidAuthorization(ctx context.Context, authorizationID string) (a Authorization, replayed bool, err error) {
	if !id.Valid(authorizationID) {
		return Authorization{}, false, ErrNotFound
	}
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		a, err = lockAuthorization(ctx, tx, authorizationID)
		if err != nil {
			return err
		}
		switch a.Status {
		case AuthorizationVoided:
			replayed = true
			return nil
		case AuthorizationAuthorized:
		default:
			return fmt.Errorf("%w: authorization %s is %s", ErrAuthorizationNotOpen, a.ID, a.Status)
		}
		a, err = s.release(ctx, tx, a, AuthorizationVoided)
		return err
	})
	if err != nil {
		return Authorization{}, false, err
	}
	return a, replayed, nil
}

// release returns an open hold to the payer and closes the authorization
// with status, which is voided for a void and expired for an expiry. The
// caller holds the authorization's row lock and has checked it is open.
func (s *Service) release(ctx context.Context, tx pgx.Tx, a Authorization, status AuthorizationStatus) (Authorization, error) {
	if _, err := tx.Exec(ctx, `SELECT 1 FROM accounts WHERE id = $1 FOR UPDATE`, a.FromAccount); err != nil {
		return Authorization{}, fmt.Errorf("lock payer: %w", err)
	}
	holdingID, err := lockHoldingAccount(ctx, tx, a.Currency)
	if err != nil {
		return Authorization{}, err
	}
	if _, err := tx.Exec(ctx,
		`UPDATE accounts SET balance = balance - $2 WHERE id = $1`, holdingID, a.Amount,
	); err != nil {
		return Authorization{}, fmt.Errorf("debit holding account: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE accounts SET balance = balance + $2 WHERE id = $1`, a.FromAccount, a.Amount,
	); err != nil {
		return Authorization{}, fmt.Errorf("credit: %w", err)
	}
	releaseID := id.New()
	if err := insertJournal(ctx, tx, releaseID, holdingID, a.FromAccount, a.Amount); err != nil {
		return Authorization{}, err
	}

	if err := tx.QueryRow(ctx,
		`UPDATE authorizations SET status = $3, release_journal_id = $2, closed_at = now()
		 WHERE id = $1 RETURNING closed_at`, a.ID, releaseID, string(status),
	).Scan(&a.ClosedAt); err != nil {
		return Authorization{}, fmt.Errorf("close authorization: %w", err)
	}
	a.Status = status

	if err := s.enqueueAuthorization(ctx, tx, a); err != nil {
		return Authorization{}, err
	}
	return a, nil
}

// lockAuthorization loads an authorization and holds its row lock until the
// transaction ends.
func lockAuthorization(ctx context.Context, tx pgx.Tx, authorizationID string) (Authorization, error) {
	a, err := scanAuthorization(tx.QueryRow(ctx,
		`SELECT `+authorizationColumns+` FROM authorizations WHERE id = $1 FOR UPDATE`, authorizationID))
	if errors.Is(err, pgx.ErrNoRows) {
		return Authorization{}, fmt.Errorf("%w: authorization %s", ErrNotFound, authorizationID)
	}
	if err != nil {
		return Authorization{}, fmt.Errorf("lock authorization: %w", err)
	}
	return a, nil
}
