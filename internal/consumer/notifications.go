package consumer

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/xeeshan16/payment-simulator/internal/payment"
)

// Notifications is a sample Handler: it records one customer notification per
// account affected by a payment or refund outcome. It stands in for any
// downstream side effect (email, push, statement line) that must happen once
// per event. Refund notifications reference the original payment.
// Authorization notifications go to the payer, whose spendable funds a hold
// changes, and reference the authorization; a capture is a payment.completed
// event and notifies both sides like any payment, referencing the payment
// and its authorization.
func Notifications(ctx context.Context, tx pgx.Tx, ev payment.Event) error {
	p := ev.Payment
	type note struct{ account, msg string }
	var notes []note
	switch ev.Type {
	case payment.EventPaymentCompleted:
		notes = []note{
			{p.FromAccount, fmt.Sprintf("You sent %s to %s", money(p.Amount, p.Currency), p.ToAccount)},
			{p.ToAccount, fmt.Sprintf("You received %s from %s", money(p.Amount, p.Currency), p.FromAccount)},
		}
	case payment.EventPaymentRejected:
		notes = []note{
			{p.FromAccount, fmt.Sprintf("Payment of %s was declined: %s", money(p.Amount, p.Currency), p.FailureReason)},
		}
	case payment.EventRefundCompleted, payment.EventRefundRejected:
		r := ev.Refund
		if r == nil {
			return fmt.Errorf("%s event %s has no refund", ev.Type, ev.EventID)
		}
		// A refund moves money from the payment's recipient back to its payer.
		if ev.Type == payment.EventRefundCompleted {
			notes = []note{
				{p.ToAccount, fmt.Sprintf("You refunded %s to %s", money(r.Amount, r.Currency), p.FromAccount)},
				{p.FromAccount, fmt.Sprintf("You received a refund of %s from %s", money(r.Amount, r.Currency), p.ToAccount)},
			}
		} else {
			notes = []note{
				{p.ToAccount, fmt.Sprintf("Refund of %s to %s was declined: %s", money(r.Amount, r.Currency), p.FromAccount, r.FailureReason)},
			}
		}
	case payment.EventAuthorizationApproved, payment.EventAuthorizationRejected,
		payment.EventAuthorizationVoided, payment.EventAuthorizationExpired:
		a := ev.Authorization
		if a == nil {
			return fmt.Errorf("%s event %s has no authorization", ev.Type, ev.EventID)
		}
		amount := money(a.Amount, a.Currency)
		var msg string
		switch ev.Type {
		case payment.EventAuthorizationApproved:
			msg = fmt.Sprintf("%s is on hold for %s", amount, a.ToAccount)
			if a.ExpiresAt != nil {
				msg += " until " + a.ExpiresAt.UTC().Format("2006-01-02 15:04 MST")
			}
		case payment.EventAuthorizationRejected:
			msg = fmt.Sprintf("Authorization of %s to %s was declined: %s", amount, a.ToAccount, a.FailureReason)
		case payment.EventAuthorizationVoided:
			msg = fmt.Sprintf("The hold of %s for %s was cancelled and the funds released", amount, a.ToAccount)
		case payment.EventAuthorizationExpired:
			msg = fmt.Sprintf("The hold of %s for %s expired and the funds were released", amount, a.ToAccount)
		}
		notes = []note{{a.FromAccount, msg}}
	default:
		return nil // unknown event types are ignored, not dead-lettered
	}
	// Authorization events carry no payment; a capture carries both.
	var paymentID, authorizationID *string
	if p.ID != "" {
		paymentID = &p.ID
	}
	if ev.Authorization != nil {
		authorizationID = &ev.Authorization.ID
	}
	for _, n := range notes {
		if _, err := tx.Exec(ctx,
			`INSERT INTO notifications (event_id, payment_id, authorization_id, account_id, message)
			 VALUES ($1, $2, $3, $4, $5)`,
			ev.EventID, paymentID, authorizationID, n.account, n.msg,
		); err != nil {
			return fmt.Errorf("insert notification: %w", err)
		}
	}
	return nil
}

// money formats minor units assuming two decimal places, which holds for the
// currencies the simulator is seeded with.
func money(minor int64, currency string) string {
	return fmt.Sprintf("%s %d.%02d", currency, minor/100, minor%100)
}
