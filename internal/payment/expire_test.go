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
	"github.com/xeeshan16/payment-simulator/internal/testutil"
)

// pastExpiry moves a hold's expiry into the past, as if its TTL had run out.
func pastExpiry(t *testing.T, pool *pgxpool.Pool, authorizationID string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(),
		`UPDATE authorizations SET expires_at = now() - interval '1 minute' WHERE id = $1`, authorizationID); err != nil {
		t.Fatalf("expire hold: %v", err)
	}
}

// Only open holds past their expiry are released, in bounded batches, and
// each goes back to the payer with an authorization.expired event.
func TestHoldExpirerReleasesOnlyExpiredHolds(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	stale1 := authorize(t, svc, "auth-1", alice.ID, bob.ID, 100)
	stale2 := authorize(t, svc, "auth-2", alice.ID, bob.ID, 200)
	fresh := authorize(t, svc, "auth-3", alice.ID, bob.ID, 300)
	voided := authorize(t, svc, "auth-4", alice.ID, bob.ID, 50)
	if _, _, err := svc.VoidAuthorization(ctx, voided.ID); err != nil {
		t.Fatal(err)
	}
	for _, a := range []payment.Authorization{stale1, stale2, voided} {
		pastExpiry(t, pool, a.ID)
	}

	e := payment.NewHoldExpirer(svc, 1, time.Millisecond, testutil.Logger(t))
	if n, err := e.ExpireOnce(ctx); err != nil || n != 1 {
		t.Fatalf("want a batch of 1, got n=%d err=%v", n, err)
	}
	if n, err := e.ExpireOnce(ctx); err != nil || n != 1 {
		t.Fatalf("want the last expired hold, got n=%d err=%v", n, err)
	}
	if n, err := e.ExpireOnce(ctx); err != nil || n != 0 {
		t.Fatalf("released holds that were not open and expired: n=%d err=%v", n, err)
	}

	want := map[string]payment.AuthorizationStatus{
		stale1.ID: payment.AuthorizationExpired,
		stale2.ID: payment.AuthorizationExpired,
		fresh.ID:  payment.AuthorizationAuthorized,
		voided.ID: payment.AuthorizationVoided,
	}
	for authorizationID, status := range want {
		a, err := svc.GetAuthorization(ctx, authorizationID)
		if err != nil {
			t.Fatal(err)
		}
		if a.Status != status {
			t.Errorf("authorization %s status = %s, want %s", authorizationID, a.Status, status)
		}
		if status == payment.AuthorizationExpired && a.ClosedAt == nil {
			t.Errorf("expired authorization %s has no closed_at", authorizationID)
		}
	}
	if got := balance(t, svc, alice.ID); got != 700 {
		t.Errorf("alice balance = %d, want 700 (only the fresh hold of 300 still held)", got)
	}
	if got := holdingBalance(t, pool, "AED"); got != 300 {
		t.Errorf("holding balance = %d, want 300", got)
	}

	var evStatus string
	if err := pool.QueryRow(ctx,
		`SELECT payload->'authorization'->>'status' FROM outbox_events
		 WHERE msg_key = $1 AND payload->>'type' = $2`, stale1.ID, payment.EventAuthorizationExpired).Scan(&evStatus); err != nil {
		t.Fatalf("load expiry event: %v", err)
	}
	if evStatus != string(payment.AuthorizationExpired) {
		t.Errorf("expiry event authorization status = %s", evStatus)
	}
	checkInvariants(t, pool)
}

// Once released, an expired hold is closed: it can be neither captured nor
// voided.
func TestExpiredHoldIsClosed(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	held := authorize(t, svc, "auth-1", alice.ID, bob.ID, 600)
	pastExpiry(t, pool, held.ID)
	if n, err := payment.NewHoldExpirer(svc, 10, time.Millisecond, testutil.Logger(t)).ExpireOnce(ctx); err != nil || n != 1 {
		t.Fatalf("expire: n=%d err=%v", n, err)
	}

	if _, _, err := svc.CaptureAuthorization(ctx, held.ID); !errors.Is(err, payment.ErrAuthorizationNotOpen) {
		t.Errorf("capture expired: want ErrAuthorizationNotOpen, got %v", err)
	}
	if _, _, err := svc.VoidAuthorization(ctx, held.ID); !errors.Is(err, payment.ErrAuthorizationNotOpen) {
		t.Errorf("void expired: want ErrAuthorizationNotOpen, got %v", err)
	}
	if got := balance(t, svc, alice.ID); got != 1_000 {
		t.Errorf("alice balance = %d, want 1000", got)
	}
	if got := balance(t, svc, bob.ID); got != 0 {
		t.Errorf("bob balance = %d, want 0", got)
	}
	checkInvariants(t, pool)
}

// Run drains a backlog larger than one batch without waiting an interval
// between full batches.
func TestHoldExpirerRunDrainsBacklog(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	for i := range 7 {
		a := authorize(t, svc, fmt.Sprintf("auth-%d", i), alice.ID, bob.ID, 10)
		pastExpiry(t, pool, a.ID)
	}

	// With a one-hour interval, Run can only finish in time by releasing
	// full batches back to back.
	e := payment.NewHoldExpirer(svc, 3, time.Hour, testutil.Logger(t))
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- e.Run(runCtx) }()
	deadline := time.Now().Add(10 * time.Second)
	for holdingBalance(t, pool, "AED") > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("holding balance %d after 10s", holdingBalance(t, pool, "AED"))
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := balance(t, svc, alice.ID); got != 1_000 {
		t.Errorf("alice balance = %d, want 1000", got)
	}
	checkInvariants(t, pool)
}

// Voids racing the expirer on the same expired holds: the authorization's
// row lock lets exactly one of them release each hold, so the money goes
// back once and every hold ends up closed one way or the other.
func TestConcurrentVoidAndExpiryReleaseTheHoldOnce(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	const holds = 10
	ids := make([]string, holds)
	for i := range holds {
		a := authorize(t, svc, fmt.Sprintf("auth-%d", i), alice.ID, bob.ID, 50)
		pastExpiry(t, pool, a.ID)
		ids[i] = a.ID
	}

	e := payment.NewHoldExpirer(svc, holds, time.Millisecond, testutil.Logger(t))
	start := make(chan struct{})
	var wg sync.WaitGroup
	var expired int
	var expireErr error
	voidErrs := make([]error, holds)
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		expired, expireErr = e.ExpireOnce(ctx)
	}()
	for i, authorizationID := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, _, voidErrs[i] = svc.VoidAuthorization(ctx, authorizationID)
		}()
	}
	close(start)
	wg.Wait()
	if expireErr != nil {
		t.Fatalf("ExpireOnce: %v", expireErr)
	}

	voided := 0
	for i, authorizationID := range ids {
		a, err := svc.GetAuthorization(ctx, authorizationID)
		if err != nil {
			t.Fatal(err)
		}
		switch a.Status {
		case payment.AuthorizationVoided:
			voided++
			if voidErrs[i] != nil {
				t.Errorf("hold %d voided but its void returned %v", i, voidErrs[i])
			}
		case payment.AuthorizationExpired:
			if !errors.Is(voidErrs[i], payment.ErrAuthorizationNotOpen) {
				t.Errorf("hold %d expired; void: want ErrAuthorizationNotOpen, got %v", i, voidErrs[i])
			}
		default:
			t.Errorf("hold %d left %s", i, a.Status)
		}
	}
	if voided+expired != holds {
		t.Errorf("%d voided + %d expired, want %d holds closed once", voided, expired, holds)
	}
	if got := balance(t, svc, alice.ID); got != 1_000 {
		t.Errorf("alice balance = %d, want 1000", got)
	}
	if got := holdingBalance(t, pool, "AED"); got != 0 {
		t.Errorf("holding balance = %d, want 0", got)
	}
	checkInvariants(t, pool)
}
