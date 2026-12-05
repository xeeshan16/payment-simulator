package payment

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/xeeshan16/payment-simulator/internal/id"
)

// RefundPayment returns part or all of a completed payment to its payer,
// exactly once per idempotency key. Keys are shared with CreatePayment, and
// the same expiry and wait rules apply (see ADR 1).
//
// A refund is a journal of its own that debits the payment's recipient and
// credits its payer; the payment and its ledger entries are never changed
// (ADR 7). The payment row is locked first, so refunds of one payment are
// decided one at a time and their completed total can never exceed the
// payment's amount. The two accounts are then locked in id order, as in a
// transfer.
//
// Refunding a rejected payment, or more than is left to refund, is the
// caller's mistake: it returns an error and does not consume the key. A
// recipient who can no longer cover the refund is a decided outcome, recorded
// as a rejected refund (ADR 4) and replayed on retry.
func (s *Service) RefundPayment(ctx context.Context, key string, req RefundPaymentRequest) (r Refund, replayed bool, err error) {
	if key == "" || len(key) > MaxIdempotencyKeyLen {
		return Refund{}, false, invalid("Idempotency-Key header is required (1-%d characters)", MaxIdempotencyKeyLen)
	}
	if err := req.normalize(); err != nil {
		return Refund{}, false, err
	}
	hash := refundRequestHash(req)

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
			if err := json.Unmarshal(body, &r); err != nil {
				return fmt.Errorf("decode stored response: %w", err)
			}
			replayed = true
			return nil
		}

		r, err = s.refund(ctx, tx, req)
		if err != nil {
			return err
		}
		body, err := json.Marshal(r)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx,
			`UPDATE idempotency_keys SET refund_id = $2, response_body = $3 WHERE key = $1`,
			key, r.ID, body)
		return err
	})
	if err != nil {
		return Refund{}, false, err
	}
	return r, replayed, nil
}

func (s *Service) refund(ctx context.Context, tx pgx.Tx, req RefundPaymentRequest) (Refund, error) {
	p, err := lockPayment(ctx, tx, req.PaymentID)
	if err != nil {
		return Refund{}, err
	}
	if p.Status != StatusCompleted {
		return Refund{}, fmt.Errorf("%w: payment %s is %s", ErrPaymentNotRefundable, p.ID, p.Status)
	}
	var refunded int64
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(sum(amount), 0) FROM refunds WHERE payment_id = $1 AND status = 'completed'`, p.ID,
	).Scan(&refunded); err != nil {
		return Refund{}, fmt.Errorf("sum refunds: %w", err)
	}
	if left := p.Amount - refunded; req.Amount > left {
		return Refund{}, fmt.Errorf("%w: %d of %d minor units left", ErrRefundExceedsPayment, left, p.Amount)
	}

	ids := []string{p.FromAccount, p.ToAccount}
	if ids[1] < ids[0] {
		ids[0], ids[1] = ids[1], ids[0]
	}
	balances := make(map[string]int64, 2)
	for _, accountID := range ids {
		var b int64
		if err := tx.QueryRow(ctx,
			`SELECT balance FROM accounts WHERE id = $1 FOR UPDATE`, accountID,
		).Scan(&b); err != nil {
			return Refund{}, fmt.Errorf("lock account: %w", err)
		}
		balances[accountID] = b
	}

	r := Refund{
		ID:        id.New(),
		PaymentID: p.ID,
		Amount:    req.Amount,
		Currency:  p.Currency,
		Reason:    req.Reason,
		Status:    StatusCompleted,
	}
	if balances[p.ToAccount] < req.Amount {
		r.Status = StatusRejected
		r.FailureReason = ReasonInsufficientFunds
	} else {
		if _, err := tx.Exec(ctx,
			`UPDATE accounts SET balance = balance - $2 WHERE id = $1`, p.ToAccount, req.Amount,
		); err != nil {
			return Refund{}, fmt.Errorf("debit: %w", err)
		}
		if _, err := tx.Exec(ctx,
			`UPDATE accounts SET balance = balance + $2 WHERE id = $1`, p.FromAccount, req.Amount,
		); err != nil {
			return Refund{}, fmt.Errorf("credit: %w", err)
		}
	}

	var reason *string
	if r.FailureReason != "" {
		reason = &r.FailureReason
	}
	if err := tx.QueryRow(ctx,
		`INSERT INTO refunds (id, payment_id, amount, currency, reason, status, failure_reason)
		 VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING created_at`,
		r.ID, r.PaymentID, r.Amount, r.Currency, r.Reason, string(r.Status), reason,
	).Scan(&r.CreatedAt); err != nil {
		return Refund{}, fmt.Errorf("insert refund: %w", err)
	}

	if r.Status == StatusCompleted {
		if err := insertJournal(ctx, tx, r.ID, p.ToAccount, p.FromAccount, r.Amount); err != nil {
			return Refund{}, err
		}
	}
	if err := s.enqueueRefund(ctx, tx, p, r); err != nil {
		return Refund{}, err
	}
	return r, nil
}

// lockPayment loads a payment and holds its row lock until the transaction
// ends.
func lockPayment(ctx context.Context, tx pgx.Tx, paymentID string) (Payment, error) {
	var p Payment
	var status string
	var reason *string
	err := tx.QueryRow(ctx,
		`SELECT id, from_account, to_account, amount, currency, reference, status, failure_reason, created_at
		 FROM payments WHERE id = $1 FOR UPDATE`, paymentID,
	).Scan(&p.ID, &p.FromAccount, &p.ToAccount, &p.Amount, &p.Currency, &p.Reference, &status, &reason, &p.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Payment{}, fmt.Errorf("%w: payment %s", ErrNotFound, paymentID)
	}
	if err != nil {
		return Payment{}, fmt.Errorf("lock payment: %w", err)
	}
	p.Status = Status(status)
	if reason != nil {
		p.FailureReason = *reason
	}
	return p, nil
}

// enqueueRefund writes the refund's outcome event. It is keyed by the
// payment id, like the payment's own event, so consumers see a payment and
// its refunds in order.
func (s *Service) enqueueRefund(ctx context.Context, tx pgx.Tx, p Payment, r Refund) error {
	ev := Event{EventID: id.New(), Type: EventRefundCompleted, OccurredAt: r.CreatedAt, Payment: p, Refund: &r}
	if r.Status == StatusRejected {
		ev.Type = EventRefundRejected
	}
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

// GetRefund returns a refund by id.
func (s *Service) GetRefund(ctx context.Context, refundID string) (Refund, error) {
	if !id.Valid(refundID) {
		return Refund{}, ErrNotFound
	}
	var r Refund
	var status string
	var reason *string
	err := s.pool.QueryRow(ctx,
		`SELECT id, payment_id, amount, currency, reason, status, failure_reason, created_at
		 FROM refunds WHERE id = $1`, refundID,
	).Scan(&r.ID, &r.PaymentID, &r.Amount, &r.Currency, &r.Reason, &status, &reason, &r.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Refund{}, ErrNotFound
	}
	if err != nil {
		return Refund{}, err
	}
	r.Status = Status(status)
	if reason != nil {
		r.FailureReason = *reason
	}
	return r, nil
}

// refundRequestHash is prefixed so a payment request and a refund request can
// never hash alike: reusing a payment's key for a refund is a key reuse.
func refundRequestHash(req RefundPaymentRequest) string {
	b, _ := json.Marshal(req)
	sum := sha256.Sum256(append([]byte("refund:"), b...))
	return hex.EncodeToString(sum[:])
}
