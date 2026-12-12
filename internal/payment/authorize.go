package payment

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/xeeshan16/payment-simulator/internal/id"
)

// AuthorizationTTL is how long an authorization holds the payer's funds.
// A hold that is neither captured nor voided within it is stale.
const AuthorizationTTL = 7 * 24 * time.Hour

// AuthorizePayment holds funds for a later capture, exactly once per
// idempotency key. Keys are shared with CreatePayment and RefundPayment, and
// the same expiry and wait rules apply (see ADR 1).
//
// A hold is a journal of its own (journal id = authorization id) that debits
// the payer and credits the currency's holding account, so the payer's
// balance is what they can still spend and the ledger keeps balancing (ADR 8).
// Both customer accounts are locked in id order, as in a transfer, and the
// holding account is locked after them.
//
// Unknown accounts and currency mismatches are the caller's mistake: an error,
// nothing written, key not consumed. A payer who cannot cover the amount is a
// decided outcome, recorded as a rejected authorization (ADR 4) and replayed
// on retry.
func (s *Service) AuthorizePayment(ctx context.Context, key string, req AuthorizePaymentRequest) (a Authorization, replayed bool, err error) {
	if key == "" || len(key) > MaxIdempotencyKeyLen {
		return Authorization{}, false, invalid("Idempotency-Key header is required (1-%d characters)", MaxIdempotencyKeyLen)
	}
	if err := req.normalize(); err != nil {
		return Authorization{}, false, err
	}
	hash := authorizeRequestHash(req)

	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		claimed, err := s.claimKey(ctx, tx, key, hash)
		if err != nil {
			return err
		}
		if !claimed {
			body, err := loadStoredResponse(ctx, tx, key, hash)
			if err != nil {
				return err
			}
			if err := json.Unmarshal(body, &a); err != nil {
				return fmt.Errorf("decode stored response: %w", err)
			}
			replayed = true
			return nil
		}

		a, err = s.authorize(ctx, tx, req)
		if err != nil {
			return err
		}
		body, err := json.Marshal(a)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx,
			`UPDATE idempotency_keys SET authorization_id = $2, response_body = $3 WHERE key = $1`,
			key, a.ID, body)
		return err
	})
	if err != nil {
		return Authorization{}, false, err
	}
	return a, replayed, nil
}

func (s *Service) authorize(ctx context.Context, tx pgx.Tx, req AuthorizePaymentRequest) (Authorization, error) {
	balances, err := lockCustomerAccounts(ctx, tx, req.FromAccount, req.ToAccount, req.Currency)
	if err != nil {
		return Authorization{}, err
	}

	a := Authorization{
		ID:          id.New(),
		FromAccount: req.FromAccount,
		ToAccount:   req.ToAccount,
		Amount:      req.Amount,
		Currency:    req.Currency,
		Reference:   req.Reference,
		Status:      AuthorizationAuthorized,
	}
	var holdingID string
	if balances[req.FromAccount] < req.Amount {
		a.Status = AuthorizationRejected
		a.FailureReason = ReasonInsufficientFunds
	} else {
		holdingID, err = lockHoldingAccount(ctx, tx, req.Currency)
		if err != nil {
			return Authorization{}, err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE accounts SET balance = balance - $2 WHERE id = $1`, req.FromAccount, req.Amount,
		); err != nil {
			return Authorization{}, fmt.Errorf("debit: %w", err)
		}
		if _, err := tx.Exec(ctx,
			`UPDATE accounts SET balance = balance + $2 WHERE id = $1`, holdingID, req.Amount,
		); err != nil {
			return Authorization{}, fmt.Errorf("credit holding account: %w", err)
		}
	}

	var reason *string
	var ttl *float64 // NULL for a rejection, so expires_at stays NULL
	if a.Status == AuthorizationRejected {
		reason = &a.FailureReason
	} else {
		secs := AuthorizationTTL.Seconds()
		ttl = &secs
	}
	if err := tx.QueryRow(ctx,
		`INSERT INTO authorizations
		 (id, from_account, to_account, amount, currency, reference, status, failure_reason, expires_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now() + make_interval(secs => $9))
		 RETURNING created_at, expires_at`,
		a.ID, a.FromAccount, a.ToAccount, a.Amount, a.Currency, a.Reference, string(a.Status), reason, ttl,
	).Scan(&a.CreatedAt, &a.ExpiresAt); err != nil {
		return Authorization{}, fmt.Errorf("insert authorization: %w", err)
	}

	if a.Status == AuthorizationAuthorized {
		if err := insertJournal(ctx, tx, a.ID, a.FromAccount, holdingID, a.Amount); err != nil {
			return Authorization{}, err
		}
	}
	if err := s.enqueueAuthorization(ctx, tx, a); err != nil {
		return Authorization{}, err
	}
	return a, nil
}

// lockHoldingAccount returns the holding account for currency, creating it
// on first use, and holds its row lock until the transaction ends. Callers
// lock customer accounts first, so every transaction takes account locks in
// the same order: customers by id, then system accounts.
func lockHoldingAccount(ctx context.Context, tx pgx.Tx, currency string) (string, error) {
	if _, err := tx.Exec(ctx,
		`INSERT INTO accounts (id, owner, currency, kind) VALUES ($1, 'system', $2, 'holding')
		 ON CONFLICT (currency) WHERE kind = 'holding' DO NOTHING`,
		id.New(), currency,
	); err != nil {
		return "", fmt.Errorf("ensure holding account: %w", err)
	}
	var holdingID string
	if err := tx.QueryRow(ctx,
		`SELECT id FROM accounts WHERE kind = 'holding' AND currency = $1 FOR UPDATE`, currency,
	).Scan(&holdingID); err != nil {
		return "", fmt.Errorf("lock holding account: %w", err)
	}
	return holdingID, nil
}

// enqueueAuthorization writes the event for an authorization's decision or
// its release (void or expiry), keyed by the authorization id so every event for it lands on one
// partition. A capture is published as a payment event instead.
func (s *Service) enqueueAuthorization(ctx context.Context, tx pgx.Tx, a Authorization) error {
	ev := Event{EventID: id.New(), OccurredAt: a.CreatedAt, Authorization: &a}
	switch a.Status {
	case AuthorizationAuthorized:
		ev.Type = EventAuthorizationApproved
	case AuthorizationRejected:
		ev.Type = EventAuthorizationRejected
	case AuthorizationVoided:
		ev.Type = EventAuthorizationVoided
		ev.OccurredAt = *a.ClosedAt
	case AuthorizationExpired:
		ev.Type = EventAuthorizationExpired
		ev.OccurredAt = *a.ClosedAt
	default:
		return fmt.Errorf("no authorization event for status %s", a.Status)
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO outbox_events (event_id, topic, msg_key, payload) VALUES ($1, $2, $3, $4)`,
		ev.EventID, s.topic, a.ID, payload)
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}

// GetAuthorization returns an authorization by id.
func (s *Service) GetAuthorization(ctx context.Context, authorizationID string) (Authorization, error) {
	if !id.Valid(authorizationID) {
		return Authorization{}, ErrNotFound
	}
	a, err := scanAuthorization(s.pool.QueryRow(ctx,
		`SELECT `+authorizationColumns+` FROM authorizations WHERE id = $1`, authorizationID))
	if errors.Is(err, pgx.ErrNoRows) {
		return Authorization{}, ErrNotFound
	}
	return a, err
}

// authorizationColumns are the columns scanAuthorization reads, in order.
const authorizationColumns = `id, from_account, to_account, amount, currency, reference, status, failure_reason,
	expires_at, payment_id, closed_at, created_at`

func scanAuthorization(row pgx.Row) (Authorization, error) {
	var a Authorization
	var status string
	var reason, paymentID *string
	if err := row.Scan(&a.ID, &a.FromAccount, &a.ToAccount, &a.Amount, &a.Currency, &a.Reference, &status, &reason,
		&a.ExpiresAt, &paymentID, &a.ClosedAt, &a.CreatedAt); err != nil {
		return Authorization{}, err
	}
	a.Status = AuthorizationStatus(status)
	if reason != nil {
		a.FailureReason = *reason
	}
	if paymentID != nil {
		a.PaymentID = *paymentID
	}
	return a, nil
}

// authorizeRequestHash is prefixed so an authorization request can never hash
// like a payment request with the same fields: reusing a payment's key for an
// authorization is a key reuse.
func authorizeRequestHash(req AuthorizePaymentRequest) string {
	b, _ := json.Marshal(req)
	sum := sha256.Sum256(append([]byte("authorize:"), b...))
	return hex.EncodeToString(sum[:])
}
