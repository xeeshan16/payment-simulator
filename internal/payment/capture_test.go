package payment_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/xeeshan16/payment-simulator/internal/payment"
)

func holdingBalance(t *testing.T, pool *pgxpool.Pool, currency string) int64 {
	t.Helper()
	var b int64
	if err := pool.QueryRow(context.Background(),
		`SELECT balance FROM accounts WHERE kind = 'holding' AND currency = $1`, currency).Scan(&b); err != nil {
		t.Fatalf("load holding account: %v", err)
	}
	return b
}

func TestCaptureMovesTheHoldToThePayee(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	held := authorize(t, svc, "auth-1", alice.ID, bob.ID, 600)

	a, replayed, err := svc.CaptureAuthorization(ctx, held.ID)
	if err != nil || replayed {
		t.Fatalf("capture: %+v replayed=%v err=%v", a, replayed, err)
	}
	if a.ID != held.ID || a.Status != payment.AuthorizationCaptured || a.PaymentID == "" || a.ClosedAt == nil {
		t.Fatalf("captured authorization = %+v", a)
	}
	if got := balance(t, svc, alice.ID); got != 400 {
		t.Errorf("alice balance = %d, want 400", got)
	}
	if got := balance(t, svc, bob.ID); got != 600 {
		t.Errorf("bob balance = %d, want 600", got)
	}
	if got := holdingBalance(t, pool, "AED"); got != 0 {
		t.Errorf("holding balance = %d, want 0", got)
	}

	p, err := svc.GetPayment(ctx, a.PaymentID)
	if err != nil {
		t.Fatalf("get captured payment: %v", err)
	}
	if p.Status != payment.StatusCompleted || p.FromAccount != alice.ID || p.ToAccount != bob.ID ||
		p.Amount != 600 || p.Currency != "AED" || p.Reference != "order 7" {
		t.Errorf("captured payment = %+v", p)
	}
	stored, err := svc.GetAuthorization(ctx, held.ID)
	if err != nil || stored.Status != payment.AuthorizationCaptured || stored.PaymentID != a.PaymentID ||
		stored.ClosedAt == nil || !stored.ClosedAt.Equal(*a.ClosedAt) {
		t.Errorf("stored authorization = %+v, %v", stored, err)
	}

	// The capture is published as the payment's own event, carrying the
	// captured authorization.
	var evType, evAuthStatus string
	if err := pool.QueryRow(ctx,
		`SELECT payload->>'type', payload->'authorization'->>'status' FROM outbox_events
		 WHERE msg_key = $1`, a.PaymentID).Scan(&evType, &evAuthStatus); err != nil {
		t.Fatalf("load capture event: %v", err)
	}
	if evType != payment.EventPaymentCompleted || evAuthStatus != string(payment.AuthorizationCaptured) {
		t.Errorf("capture event type=%s authorization status=%s", evType, evAuthStatus)
	}

	// A retried capture replays the outcome and pays nothing more.
	again, replayed, err := svc.CaptureAuthorization(ctx, held.ID)
	if err != nil || !replayed || again.PaymentID != a.PaymentID {
		t.Errorf("retried capture: %+v replayed=%v err=%v, want replay of %+v", again, replayed, err, a)
	}
	if got := balance(t, svc, bob.ID); got != 600 {
		t.Errorf("bob balance = %d after a retried capture, want 600", got)
	}
	if _, _, err := svc.VoidAuthorization(ctx, held.ID); !errors.Is(err, payment.ErrAuthorizationNotOpen) {
		t.Errorf("void after capture: want ErrAuthorizationNotOpen, got %v", err)
	}

	// The captured payment refunds like a direct one.
	r, _, err := svc.RefundPayment(ctx, "refund-1", payment.RefundPaymentRequest{PaymentID: a.PaymentID, Amount: 200})
	if err != nil || r.Status != payment.StatusCompleted {
		t.Fatalf("refund captured payment: %+v, %v", r, err)
	}
	if got := balance(t, svc, alice.ID); got != 600 {
		t.Errorf("alice balance = %d after refund, want 600", got)
	}
	checkInvariants(t, pool)
}

func TestVoidReturnsTheHoldToThePayer(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	held := authorize(t, svc, "auth-1", alice.ID, bob.ID, 600)

	a, replayed, err := svc.VoidAuthorization(ctx, held.ID)
	if err != nil || replayed {
		t.Fatalf("void: %+v replayed=%v err=%v", a, replayed, err)
	}
	if a.Status != payment.AuthorizationVoided || a.PaymentID != "" || a.ClosedAt == nil {
		t.Fatalf("voided authorization = %+v", a)
	}
	if got := balance(t, svc, alice.ID); got != 1_000 {
		t.Errorf("alice balance = %d, want 1000", got)
	}
	if got := balance(t, svc, bob.ID); got != 0 {
		t.Errorf("bob balance = %d, want 0", got)
	}
	if got := holdingBalance(t, pool, "AED"); got != 0 {
		t.Errorf("holding balance = %d, want 0", got)
	}

	var evStatus string
	if err := pool.QueryRow(ctx,
		`SELECT payload->'authorization'->>'status' FROM outbox_events
		 WHERE msg_key = $1 AND payload->>'type' = $2`, held.ID, payment.EventAuthorizationVoided).Scan(&evStatus); err != nil {
		t.Fatalf("load void event: %v", err)
	}
	if evStatus != string(payment.AuthorizationVoided) {
		t.Errorf("void event authorization status = %s", evStatus)
	}

	again, replayed, err := svc.VoidAuthorization(ctx, held.ID)
	if err != nil || !replayed || again.Status != payment.AuthorizationVoided {
		t.Errorf("retried void: %+v replayed=%v err=%v", again, replayed, err)
	}
	if got := balance(t, svc, alice.ID); got != 1_000 {
		t.Errorf("alice balance = %d after a retried void, want 1000", got)
	}
	if _, _, err := svc.CaptureAuthorization(ctx, held.ID); !errors.Is(err, payment.ErrAuthorizationNotOpen) {
		t.Errorf("capture after void: want ErrAuthorizationNotOpen, got %v", err)
	}
	checkInvariants(t, pool)
}

func TestCaptureAndVoidRefuseWhatHoldsNothing(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 100)
	bob := open(t, svc, "bob", "AED", 0)
	rejected := authorize(t, svc, "auth-1", alice.ID, bob.ID, 600)
	if rejected.Status != payment.AuthorizationRejected {
		t.Fatalf("authorization = %+v, want rejected", rejected)
	}

	if _, _, err := svc.CaptureAuthorization(ctx, rejected.ID); !errors.Is(err, payment.ErrAuthorizationNotOpen) {
		t.Errorf("capture rejected: want ErrAuthorizationNotOpen, got %v", err)
	}
	if _, _, err := svc.VoidAuthorization(ctx, rejected.ID); !errors.Is(err, payment.ErrAuthorizationNotOpen) {
		t.Errorf("void rejected: want ErrAuthorizationNotOpen, got %v", err)
	}
	for _, missing := range []string{"00000000-0000-4000-8000-000000000000", "not-a-uuid"} {
		if _, _, err := svc.CaptureAuthorization(ctx, missing); !errors.Is(err, payment.ErrNotFound) {
			t.Errorf("capture %q: want ErrNotFound, got %v", missing, err)
		}
		if _, _, err := svc.VoidAuthorization(ctx, missing); !errors.Is(err, payment.ErrNotFound) {
			t.Errorf("void %q: want ErrNotFound, got %v", missing, err)
		}
	}
	if got := balance(t, svc, alice.ID); got != 100 {
		t.Errorf("alice balance = %d, want 100", got)
	}
	checkInvariants(t, pool)
}

// A hold past its expiry can no longer be captured, but it still holds the
// funds until it is voided or the expiry job releases it.
func TestExpiredHoldCannotBeCapturedButCanBeVoided(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	held := authorize(t, svc, "auth-1", alice.ID, bob.ID, 600)
	if _, err := pool.Exec(ctx,
		`UPDATE authorizations SET expires_at = now() - interval '1 minute' WHERE id = $1`, held.ID); err != nil {
		t.Fatalf("expire hold: %v", err)
	}

	if _, _, err := svc.CaptureAuthorization(ctx, held.ID); !errors.Is(err, payment.ErrAuthorizationExpired) {
		t.Fatalf("capture expired hold: want ErrAuthorizationExpired, got %v", err)
	}
	if got := balance(t, svc, bob.ID); got != 0 {
		t.Errorf("bob balance = %d, want 0", got)
	}
	if got := holdingBalance(t, pool, "AED"); got != 600 {
		t.Errorf("holding balance = %d after a refused capture, want 600", got)
	}

	if a, _, err := svc.VoidAuthorization(ctx, held.ID); err != nil || a.Status != payment.AuthorizationVoided {
		t.Fatalf("void expired hold: %+v, %v", a, err)
	}
	if got := balance(t, svc, alice.ID); got != 1_000 {
		t.Errorf("alice balance = %d, want 1000", got)
	}
	checkInvariants(t, pool)
}

// Captures and voids of one hold racing each other: the authorization's row
// lock lets exactly one side close it. Every request on the winning side
// sees the same outcome, and every request on the losing side is refused.
func TestConcurrentCaptureAndVoidCloseTheHoldOnce(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	held := authorize(t, svc, "auth-1", alice.ID, bob.ID, 600)

	const n = 20
	results := make([]payment.Authorization, n)
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if i%2 == 0 {
				results[i], _, errs[i] = svc.CaptureAuthorization(context.Background(), held.ID)
			} else {
				results[i], _, errs[i] = svc.VoidAuthorization(context.Background(), held.ID)
			}
		}()
	}
	close(start)
	wg.Wait()

	final, err := svc.GetAuthorization(context.Background(), held.ID)
	if err != nil {
		t.Fatal(err)
	}
	for i := range n {
		captureCall := i%2 == 0
		won := captureCall == (final.Status == payment.AuthorizationCaptured)
		switch {
		case won && (errs[i] != nil || results[i].Status != final.Status || results[i].PaymentID != final.PaymentID):
			t.Errorf("request %d on the winning side: %+v, %v; final %+v", i, results[i], errs[i], final)
		case !won && !errors.Is(errs[i], payment.ErrAuthorizationNotOpen):
			t.Errorf("request %d on the losing side: want ErrAuthorizationNotOpen, got %+v, %v", i, results[i], errs[i])
		}
	}

	wantAlice, wantBob := int64(1_000), int64(0)
	if final.Status == payment.AuthorizationCaptured {
		wantAlice, wantBob = 400, 600
	}
	if got := balance(t, svc, alice.ID); got != wantAlice {
		t.Errorf("alice balance = %d, want %d", got, wantAlice)
	}
	if got := balance(t, svc, bob.ID); got != wantBob {
		t.Errorf("bob balance = %d, want %d", got, wantBob)
	}
	checkInvariants(t, pool)
}
