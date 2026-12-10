package payment_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/xeeshan16/payment-simulator/internal/payment"
)

func authorize(t *testing.T, svc *payment.Service, key, from, to string, amount int64) payment.Authorization {
	t.Helper()
	a, _, err := svc.AuthorizePayment(context.Background(), key, payment.AuthorizePaymentRequest{
		FromAccount: from, ToAccount: to, Amount: amount, Currency: "AED", Reference: "order 7",
	})
	if err != nil {
		t.Fatalf("authorize %s: %v", key, err)
	}
	return a
}

func TestAuthorizationHoldsFunds(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)

	a := authorize(t, svc, "auth-1", alice.ID, bob.ID, 600)
	if a.Status != payment.AuthorizationAuthorized || a.FailureReason != "" ||
		a.FromAccount != alice.ID || a.ToAccount != bob.ID || a.Amount != 600 || a.Reference != "order 7" {
		t.Fatalf("unexpected authorization: %+v", a)
	}
	if a.ExpiresAt == nil {
		t.Fatal("authorized hold has no expiry")
	}
	if ttl := a.ExpiresAt.Sub(a.CreatedAt); ttl < payment.AuthorizationTTL-time.Second || ttl > payment.AuthorizationTTL+time.Second {
		t.Errorf("hold expires %v after creation, want %v", ttl, payment.AuthorizationTTL)
	}

	// The held amount has left the payer but not reached the payee.
	if got := balance(t, svc, alice.ID); got != 400 {
		t.Errorf("alice balance = %d, want 400", got)
	}
	if got := balance(t, svc, bob.ID); got != 0 {
		t.Errorf("bob balance = %d, want 0", got)
	}
	var holding int64
	if err := pool.QueryRow(ctx,
		`SELECT balance FROM accounts WHERE kind = 'holding' AND currency = 'AED'`).Scan(&holding); err != nil {
		t.Fatalf("load holding account: %v", err)
	}
	if holding != 600 {
		t.Errorf("holding balance = %d, want 600", holding)
	}

	stored, err := svc.GetAuthorization(ctx, a.ID)
	if err != nil {
		t.Fatalf("get authorization: %v", err)
	}
	if stored.ID != a.ID || stored.Status != a.Status || !stored.CreatedAt.Equal(a.CreatedAt) ||
		stored.ExpiresAt == nil || !stored.ExpiresAt.Equal(*a.ExpiresAt) {
		t.Errorf("stored authorization = %+v, want %+v", stored, a)
	}

	var evType string
	var hasPayment bool
	if err := pool.QueryRow(ctx,
		`SELECT payload->>'type', payload ? 'payment' FROM outbox_events
		 WHERE msg_key = $1 AND payload->'authorization'->>'id' = $1`, a.ID).Scan(&evType, &hasPayment); err != nil {
		t.Fatalf("load authorization event: %v", err)
	}
	if evType != payment.EventAuthorizationApproved || hasPayment {
		t.Errorf("authorization event type=%s has payment=%v", evType, hasPayment)
	}

	// Held funds cannot be spent twice: only what is left is available.
	p, _, err := svc.CreatePayment(ctx, "pay-1", payment.CreatePaymentRequest{
		FromAccount: alice.ID, ToAccount: bob.ID, Amount: 401, Currency: "AED",
	})
	if err != nil || p.Status != payment.StatusRejected {
		t.Errorf("payment over the unheld balance: %+v, %v", p, err)
	}
	second := authorize(t, svc, "auth-2", alice.ID, bob.ID, 400)
	if second.Status != payment.AuthorizationAuthorized {
		t.Errorf("hold of the remaining balance: %+v", second)
	}
	checkInvariants(t, pool)
}

func TestAuthorizationThePayerCannotCoverIsRecordedAsRejected(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 100)
	bob := open(t, svc, "bob", "AED", 0)

	a := authorize(t, svc, "auth-1", alice.ID, bob.ID, 600)
	if a.Status != payment.AuthorizationRejected || a.FailureReason != payment.ReasonInsufficientFunds {
		t.Fatalf("unexpected authorization: %+v", a)
	}
	if a.ExpiresAt != nil {
		t.Errorf("rejected authorization expires at %v, want no expiry", a.ExpiresAt)
	}
	if got := balance(t, svc, alice.ID); got != 100 {
		t.Errorf("alice balance = %d, want 100", got)
	}

	stored, err := svc.GetAuthorization(ctx, a.ID)
	if err != nil || stored.Status != payment.AuthorizationRejected ||
		stored.FailureReason != payment.ReasonInsufficientFunds || stored.ExpiresAt != nil {
		t.Errorf("stored authorization = %+v, %v", stored, err)
	}

	var evType string
	if err := pool.QueryRow(ctx,
		`SELECT payload->>'type' FROM outbox_events WHERE msg_key = $1`, a.ID).Scan(&evType); err != nil {
		t.Fatalf("load authorization event: %v", err)
	}
	if evType != payment.EventAuthorizationRejected {
		t.Errorf("event type = %s, want %s", evType, payment.EventAuthorizationRejected)
	}

	// The rejection is the key's decided outcome: a retry replays it even
	// though the payer could cover the amount by now.
	dave := open(t, svc, "dave", "AED", 1_000)
	pay(t, svc, "top-up", dave.ID, alice.ID, 1_000)
	again, replayed, err := svc.AuthorizePayment(ctx, "auth-1", payment.AuthorizePaymentRequest{
		FromAccount: alice.ID, ToAccount: bob.ID, Amount: 600, Currency: "AED", Reference: "order 7",
	})
	if err != nil || !replayed || again.ID != a.ID || again.Status != payment.AuthorizationRejected {
		t.Errorf("retry after top-up: %+v replayed=%v err=%v, want replay of %+v", again, replayed, err, a)
	}
	if got := balance(t, svc, alice.ID); got != 1_100 {
		t.Errorf("alice balance = %d, want 1100", got)
	}
	checkInvariants(t, pool)
}

func TestAuthorizationKeysAreIdempotent(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	req := payment.AuthorizePaymentRequest{FromAccount: alice.ID, ToAccount: bob.ID, Amount: 300, Currency: "aed"}

	first, replayed, err := svc.AuthorizePayment(ctx, "auth-1", req)
	if err != nil || replayed {
		t.Fatalf("first authorization: %+v replayed=%v err=%v", first, replayed, err)
	}
	again, replayed, err := svc.AuthorizePayment(ctx, "auth-1", req)
	if err != nil || !replayed || again.ID != first.ID || again.ExpiresAt == nil || !again.ExpiresAt.Equal(*first.ExpiresAt) {
		t.Fatalf("retry: %+v replayed=%v err=%v, want replay of %+v", again, replayed, err, first)
	}
	if got := balance(t, svc, alice.ID); got != 700 {
		t.Errorf("alice balance = %d after a retried hold, want 700", got)
	}

	changed := req
	changed.Amount = 301
	if _, _, err := svc.AuthorizePayment(ctx, "auth-1", changed); !errors.Is(err, payment.ErrIdempotencyKeyReused) {
		t.Errorf("same key, different amount: want ErrIdempotencyKeyReused, got %v", err)
	}

	// Payments and authorizations share one key namespace, and identical
	// fields do not make the two requests the same.
	pay(t, svc, "pay-1", alice.ID, bob.ID, 300)
	if _, _, err := svc.AuthorizePayment(ctx, "pay-1", req); !errors.Is(err, payment.ErrIdempotencyKeyReused) {
		t.Errorf("payment key reused for an authorization: want ErrIdempotencyKeyReused, got %v", err)
	}
	if _, _, err := svc.CreatePayment(ctx, "auth-1", payment.CreatePaymentRequest(req)); !errors.Is(err, payment.ErrIdempotencyKeyReused) {
		t.Errorf("authorization key reused for a payment: want ErrIdempotencyKeyReused, got %v", err)
	}
	checkInvariants(t, pool)
}

func TestAuthorizationErrorsDoNotConsumeTheKey(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	carol := open(t, svc, "carol", "USD", 0)
	const unknown = "00000000-0000-4000-8000-000000000000"

	cases := []struct {
		name string
		req  payment.AuthorizePaymentRequest
		want error
	}{
		{"unknown payee", payment.AuthorizePaymentRequest{FromAccount: alice.ID, ToAccount: unknown, Amount: 1, Currency: "AED"}, payment.ErrNotFound},
		{"currency mismatch", payment.AuthorizePaymentRequest{FromAccount: alice.ID, ToAccount: carol.ID, Amount: 1, Currency: "AED"}, payment.ErrCurrencyMismatch},
	}
	for _, tc := range cases {
		if _, _, err := svc.AuthorizePayment(ctx, "auth-1", tc.req); !errors.Is(err, tc.want) {
			t.Errorf("%s: want %v, got %v", tc.name, tc.want, err)
		}
	}

	a, replayed, err := svc.AuthorizePayment(ctx, "auth-1", payment.AuthorizePaymentRequest{
		FromAccount: alice.ID, ToAccount: bob.ID, Amount: 1, Currency: "AED",
	})
	if err != nil || replayed || a.Status != payment.AuthorizationAuthorized {
		t.Fatalf("corrected request on the same key: %+v replayed=%v err=%v", a, replayed, err)
	}
	if _, err := svc.GetAuthorization(ctx, unknown); !errors.Is(err, payment.ErrNotFound) {
		t.Errorf("get unknown authorization: want ErrNotFound, got %v", err)
	}
	if _, err := svc.GetAuthorization(ctx, "not-a-uuid"); !errors.Is(err, payment.ErrNotFound) {
		t.Errorf("get malformed authorization id: want ErrNotFound, got %v", err)
	}
	checkInvariants(t, pool)
}

func TestAuthorizationValidation(t *testing.T) {
	t.Parallel()
	svc, _ := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	valid := payment.AuthorizePaymentRequest{FromAccount: alice.ID, ToAccount: bob.ID, Amount: 1, Currency: "AED"}

	if _, _, err := svc.AuthorizePayment(ctx, "", valid); err == nil {
		t.Error("missing idempotency key: want an error")
	}
	for name, mutate := range map[string]func(*payment.AuthorizePaymentRequest){
		"same account":    func(r *payment.AuthorizePaymentRequest) { r.ToAccount = r.FromAccount },
		"zero amount":     func(r *payment.AuthorizePaymentRequest) { r.Amount = 0 },
		"bad currency":    func(r *payment.AuthorizePaymentRequest) { r.Currency = "DIRHAM" },
		"malformed payer": func(r *payment.AuthorizePaymentRequest) { r.FromAccount = "alice" },
	} {
		req := valid
		mutate(&req)
		_, _, err := svc.AuthorizePayment(ctx, "auth-1", req)
		var ve *payment.ValidationError
		if !errors.As(err, &ve) {
			t.Errorf("%s: want ValidationError, got %v", name, err)
		}
	}
}

// Many holds on one account at once, each with its own key: the payer's row
// lock decides them one at a time, so exactly as many are authorized as the
// balance covers and the rest are rejected.
func TestConcurrentAuthorizationsNeverHoldMoreThanTheBalance(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)

	const n, each = 20, 300
	results := make([]payment.Authorization, n)
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results[i], _, errs[i] = svc.AuthorizePayment(context.Background(), fmt.Sprintf("auth-%d", i),
				payment.AuthorizePaymentRequest{FromAccount: alice.ID, ToAccount: bob.ID, Amount: each, Currency: "AED"})
		}()
	}
	close(start)
	wg.Wait()

	var authorized, rejected int
	for i, err := range errs {
		if err != nil {
			t.Fatalf("authorization %d: %v", i, err)
		}
		switch results[i].Status {
		case payment.AuthorizationAuthorized:
			authorized++
		case payment.AuthorizationRejected:
			rejected++
		}
	}
	if want := 1_000 / each; authorized != want || rejected != n-want {
		t.Errorf("authorized=%d rejected=%d, want %d and %d", authorized, rejected, want, n-want)
	}
	if got := balance(t, svc, alice.ID); got != 1_000%each {
		t.Errorf("alice balance = %d, want %d", got, 1_000%each)
	}
	checkInvariants(t, pool)
}
