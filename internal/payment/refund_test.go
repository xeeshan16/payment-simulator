package payment_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/xeeshan16/payment-simulator/internal/payment"
)

// pay makes a completed payment of amount from one account to another.
func pay(t *testing.T, svc *payment.Service, key, from, to string, amount int64) payment.Payment {
	t.Helper()
	p, _, err := svc.CreatePayment(context.Background(), key, payment.CreatePaymentRequest{
		FromAccount: from, ToAccount: to, Amount: amount, Currency: "AED",
	})
	if err != nil {
		t.Fatalf("create payment: %v", err)
	}
	if p.Status != payment.StatusCompleted {
		t.Fatalf("payment %s: %s/%s", key, p.Status, p.FailureReason)
	}
	return p
}

func TestFullRefundReturnsTheMoney(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	p := pay(t, svc, "pay-1", alice.ID, bob.ID, 600)

	r, replayed, err := svc.RefundPayment(ctx, "refund-1", payment.RefundPaymentRequest{
		PaymentID: p.ID, Amount: 600, Reason: "order cancelled",
	})
	if err != nil {
		t.Fatalf("refund: %v", err)
	}
	if replayed {
		t.Error("first refund reported as replayed")
	}
	if r.Status != payment.StatusCompleted || r.PaymentID != p.ID || r.Currency != "AED" || r.Amount != 600 {
		t.Fatalf("unexpected refund: %+v", r)
	}
	if got := balance(t, svc, alice.ID); got != 1_000 {
		t.Errorf("alice balance = %d, want 1000", got)
	}
	if got := balance(t, svc, bob.ID); got != 0 {
		t.Errorf("bob balance = %d, want 0", got)
	}

	stored, err := svc.GetRefund(ctx, r.ID)
	if err != nil {
		t.Fatalf("get refund: %v", err)
	}
	if stored.ID != r.ID || stored.Reason != "order cancelled" || !stored.CreatedAt.Equal(r.CreatedAt) {
		t.Errorf("stored refund = %+v, want %+v", stored, r)
	}

	// The original payment is untouched: same row, same journal.
	original, err := svc.GetPayment(ctx, p.ID)
	if err != nil || original.Status != payment.StatusCompleted || original.Amount != 600 {
		t.Errorf("original payment after refund: %+v, %v", original, err)
	}
	var paymentEntries int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM ledger_entries WHERE journal_id = $1`, p.ID).Scan(&paymentEntries); err != nil {
		t.Fatal(err)
	}
	if paymentEntries != 2 {
		t.Errorf("payment journal has %d entries, want 2", paymentEntries)
	}

	var evType, evPayment string
	if err := pool.QueryRow(ctx,
		`SELECT payload->>'type', payload->'payment'->>'id' FROM outbox_events
		 WHERE payload->'refund'->>'id' = $1`, r.ID).Scan(&evType, &evPayment); err != nil {
		t.Fatalf("load refund event: %v", err)
	}
	if evType != payment.EventRefundCompleted || evPayment != p.ID {
		t.Errorf("refund event type=%s payment=%s", evType, evPayment)
	}
	checkInvariants(t, pool)
}

func TestPartialRefundsCannotExceedThePayment(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 500)
	p := pay(t, svc, "pay-1", alice.ID, bob.ID, 300)

	for i, amount := range []int64{100, 150} {
		r, _, err := svc.RefundPayment(ctx, fmt.Sprintf("refund-%d", i), payment.RefundPaymentRequest{
			PaymentID: p.ID, Amount: amount,
		})
		if err != nil || r.Status != payment.StatusCompleted {
			t.Fatalf("refund %d of %d: %+v, %v", i, amount, r, err)
		}
	}

	// 50 is left. Asking for more is the caller's mistake: an error that
	// leaves the key free for a corrected request.
	_, _, err := svc.RefundPayment(ctx, "refund-last", payment.RefundPaymentRequest{PaymentID: p.ID, Amount: 51})
	if !errors.Is(err, payment.ErrRefundExceedsPayment) {
		t.Fatalf("want ErrRefundExceedsPayment, got %v", err)
	}
	r, replayed, err := svc.RefundPayment(ctx, "refund-last", payment.RefundPaymentRequest{PaymentID: p.ID, Amount: 50})
	if err != nil || replayed || r.Status != payment.StatusCompleted {
		t.Fatalf("corrected refund on the same key: %+v replayed=%v err=%v", r, replayed, err)
	}
	if _, _, err := svc.RefundPayment(ctx, "refund-extra", payment.RefundPaymentRequest{PaymentID: p.ID, Amount: 1}); !errors.Is(err, payment.ErrRefundExceedsPayment) {
		t.Fatalf("refund of a fully refunded payment: want ErrRefundExceedsPayment, got %v", err)
	}
	if got := balance(t, svc, alice.ID); got != 1_000 {
		t.Errorf("alice balance = %d, want 1000", got)
	}
	if got := balance(t, svc, bob.ID); got != 500 {
		t.Errorf("bob balance = %d, want 500", got)
	}
	checkInvariants(t, pool)
}

func TestOnlyCompletedPaymentsCanBeRefunded(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 100)
	bob := open(t, svc, "bob", "AED", 0)
	declined, _, err := svc.CreatePayment(ctx, "pay-1", payment.CreatePaymentRequest{
		FromAccount: alice.ID, ToAccount: bob.ID, Amount: 500, Currency: "AED",
	})
	if err != nil || declined.Status != payment.StatusRejected {
		t.Fatalf("declined payment: %+v, %v", declined, err)
	}

	_, _, err = svc.RefundPayment(ctx, "refund-1", payment.RefundPaymentRequest{PaymentID: declined.ID, Amount: 1})
	if !errors.Is(err, payment.ErrPaymentNotRefundable) {
		t.Fatalf("refund of a rejected payment: want ErrPaymentNotRefundable, got %v", err)
	}
	_, _, err = svc.RefundPayment(ctx, "refund-2", payment.RefundPaymentRequest{
		PaymentID: "00000000-0000-7000-8000-000000000000", Amount: 1,
	})
	if !errors.Is(err, payment.ErrNotFound) {
		t.Fatalf("refund of an unknown payment: want ErrNotFound, got %v", err)
	}
	var keys int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM idempotency_keys WHERE key IN ('refund-1', 'refund-2')`).Scan(&keys); err != nil {
		t.Fatal(err)
	}
	if keys != 0 {
		t.Errorf("%d keys consumed by failed refunds, want 0", keys)
	}
	checkInvariants(t, pool)
}

// A recipient who has already spent the money cannot cover the refund. That
// is a decided outcome: recorded as rejected, replayed on retry, and not
// counted against what is left to refund.
func TestRefundTheRecipientCannotCoverIsRecordedAsRejected(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	carol := open(t, svc, "carol", "AED", 0)
	p := pay(t, svc, "pay-1", alice.ID, bob.ID, 400)
	pay(t, svc, "pay-2", bob.ID, carol.ID, 300)

	req := payment.RefundPaymentRequest{PaymentID: p.ID, Amount: 400}
	r, _, err := svc.RefundPayment(ctx, "refund-1", req)
	if err != nil {
		t.Fatalf("refund: %v", err)
	}
	if r.Status != payment.StatusRejected || r.FailureReason != payment.ReasonInsufficientFunds {
		t.Fatalf("want rejected/insufficient_funds, got %s/%s", r.Status, r.FailureReason)
	}
	again, replayed, err := svc.RefundPayment(ctx, "refund-1", req)
	if err != nil || !replayed || again.ID != r.ID || again.Status != payment.StatusRejected {
		t.Fatalf("retry of a rejected refund: %+v replayed=%v err=%v", again, replayed, err)
	}
	if got := balance(t, svc, bob.ID); got != 100 {
		t.Errorf("bob balance = %d, want 100", got)
	}

	// The rejection used up nothing: the full amount can still be refunded
	// once the recipient has the money.
	pay(t, svc, "pay-3", carol.ID, bob.ID, 300)
	r, _, err = svc.RefundPayment(ctx, "refund-2", req)
	if err != nil || r.Status != payment.StatusCompleted {
		t.Fatalf("refund after top-up: %+v, %v", r, err)
	}
	if got := balance(t, svc, alice.ID); got != 1_000 {
		t.Errorf("alice balance = %d, want 1000", got)
	}
	checkInvariants(t, pool)
}

func TestRefundKeysAreIdempotent(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	p := pay(t, svc, "pay-1", alice.ID, bob.ID, 500)
	req := payment.RefundPaymentRequest{PaymentID: p.ID, Amount: 200}

	first, _, err := svc.RefundPayment(ctx, "refund-1", req)
	if err != nil {
		t.Fatal(err)
	}
	second, replayed, err := svc.RefundPayment(ctx, "refund-1", req)
	if err != nil {
		t.Fatal(err)
	}
	if !replayed || second.ID != first.ID || !second.CreatedAt.Equal(first.CreatedAt) {
		t.Errorf("replay differs from original:\n first=%+v\nsecond=%+v replayed=%v", first, second, replayed)
	}
	if got := balance(t, svc, alice.ID); got != 700 {
		t.Errorf("alice refunded twice: balance %d", got)
	}

	if _, _, err := svc.RefundPayment(ctx, "refund-1", payment.RefundPaymentRequest{PaymentID: p.ID, Amount: 201}); !errors.Is(err, payment.ErrIdempotencyKeyReused) {
		t.Errorf("same key, different refund: want ErrIdempotencyKeyReused, got %v", err)
	}
	// Payments and refunds share one key namespace.
	if _, _, err := svc.RefundPayment(ctx, "pay-1", req); !errors.Is(err, payment.ErrIdempotencyKeyReused) {
		t.Errorf("payment key reused for a refund: want ErrIdempotencyKeyReused, got %v", err)
	}
	if _, _, err := svc.CreatePayment(ctx, "refund-1", payment.CreatePaymentRequest{
		FromAccount: alice.ID, ToAccount: bob.ID, Amount: 1, Currency: "AED",
	}); !errors.Is(err, payment.ErrIdempotencyKeyReused) {
		t.Errorf("refund key reused for a payment: want ErrIdempotencyKeyReused, got %v", err)
	}
	checkInvariants(t, pool)
}

// An expired refund key can be taken over by a payment: the claim clears the
// key's refund binding as well as its payment binding.
func TestExpiredRefundKeyCanBeReusedForAPayment(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	p := pay(t, svc, "pay-1", alice.ID, bob.ID, 500)
	r, _, err := svc.RefundPayment(ctx, "shared-key", payment.RefundPaymentRequest{PaymentID: p.ID, Amount: 100})
	if err != nil {
		t.Fatal(err)
	}
	ageRefundKey(t, pool, "shared-key", r.ID, payment.IdempotencyKeyTTL+time.Minute)

	np, replayed, err := svc.CreatePayment(ctx, "shared-key", payment.CreatePaymentRequest{
		FromAccount: alice.ID, ToAccount: bob.ID, Amount: 50, Currency: "AED",
	})
	if err != nil || replayed || np.Status != payment.StatusCompleted {
		t.Fatalf("payment on an expired refund key: %+v replayed=%v err=%v", np, replayed, err)
	}
	if stored, err := svc.GetRefund(ctx, r.ID); err != nil || stored.Status != payment.StatusCompleted {
		t.Errorf("refund after its key expired: %+v, %v", stored, err)
	}
	checkInvariants(t, pool)
}

// ageRefundKey moves a key and the refund it is bound to into the past.
func ageRefundKey(t *testing.T, pool *pgxpool.Pool, key, refundID string, age time.Duration) {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx,
		`UPDATE refunds SET created_at = now() - make_interval(secs => $2) WHERE id = $1`,
		refundID, age.Seconds()); err != nil {
		t.Fatalf("age refund: %v", err)
	}
	if _, err := pool.Exec(ctx,
		`UPDATE idempotency_keys SET created_at = now() - make_interval(secs => $2) WHERE key = $1`,
		key, age.Seconds()); err != nil {
		t.Fatalf("age key: %v", err)
	}
}

// Many refunds of one payment at once, each with its own key: the payment row
// lock decides them one at a time, so exactly as many complete as the payment
// covers and the rest are turned away.
func TestConcurrentRefundsNeverExceedThePayment(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	p := pay(t, svc, "pay-1", alice.ID, bob.ID, 1_000)

	const n, each = 20, 100
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, _, errs[i] = svc.RefundPayment(context.Background(), fmt.Sprintf("refund-%d", i),
				payment.RefundPaymentRequest{PaymentID: p.ID, Amount: each})
		}()
	}
	close(start)
	wg.Wait()

	var completed, turnedAway int
	for i, err := range errs {
		switch {
		case err == nil:
			completed++
		case errors.Is(err, payment.ErrRefundExceedsPayment):
			turnedAway++
		default:
			t.Fatalf("refund %d: %v", i, err)
		}
	}
	if completed != 1_000/each || turnedAway != n-1_000/each {
		t.Errorf("completed=%d turned away=%d, want %d and %d", completed, turnedAway, 1_000/each, n-1_000/each)
	}
	if got := balance(t, svc, alice.ID); got != 1_000 {
		t.Errorf("alice balance = %d, want 1000", got)
	}
	checkInvariants(t, pool)
}

func TestRefundValidation(t *testing.T) {
	t.Parallel()
	svc, _ := setup(t)
	pid := "0190a1b2-0000-7000-8000-000000000001"
	long := make([]byte, 141)
	for i := range long {
		long[i] = 'x'
	}
	cases := []struct {
		name string
		key  string
		req  payment.RefundPaymentRequest
	}{
		{"missing key", "", payment.RefundPaymentRequest{PaymentID: pid, Amount: 1}},
		{"bad payment id", "k", payment.RefundPaymentRequest{PaymentID: "x", Amount: 1}},
		{"zero amount", "k", payment.RefundPaymentRequest{PaymentID: pid, Amount: 0}},
		{"negative amount", "k", payment.RefundPaymentRequest{PaymentID: pid, Amount: -5}},
		{"long reason", "k", payment.RefundPaymentRequest{PaymentID: pid, Amount: 1, Reason: string(long)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := svc.RefundPayment(context.Background(), tc.key, tc.req)
			var ve *payment.ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("want ValidationError, got %v", err)
			}
		})
	}
}
