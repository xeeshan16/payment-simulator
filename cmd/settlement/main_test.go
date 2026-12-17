package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/xeeshan16/payment-simulator/internal/payment"
	"github.com/xeeshan16/payment-simulator/internal/testutil"
)

func TestGenerateThenMatch(t *testing.T) {
	t.Parallel()
	pool := testutil.NewDB(t)
	ctx := context.Background()
	svc := payment.NewService(pool, "payments.events")
	alice, err := svc.OpenAccount(ctx, payment.OpenAccountRequest{Owner: "alice", Currency: "AED", OpeningBalance: 100})
	if err != nil {
		t.Fatal(err)
	}
	bob, err := svc.OpenAccount(ctx, payment.OpenAccountRequest{Owner: "bob", Currency: "AED"})
	if err != nil {
		t.Fatal(err)
	}
	p, _, err := svc.CreatePayment(ctx, "pay-1", payment.CreatePaymentRequest{
		FromAccount: alice.ID, ToAccount: bob.ID, Amount: 40, Currency: "AED",
	})
	if err != nil {
		t.Fatal(err)
	}
	day := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	if _, err := pool.Exec(ctx, `UPDATE payments SET created_at = $2 WHERE id = $1`, p.ID, day.Add(9*time.Hour)); err != nil {
		t.Fatal(err)
	}

	var file bytes.Buffer
	if err := generate(ctx, pool, day, &file); err != nil {
		t.Fatal(err)
	}
	if want := "payment_id,currency,amount\n" + p.ID + ",AED,40\n"; file.String() != want {
		t.Fatalf("file = %q, want %q", file.String(), want)
	}

	var out bytes.Buffer
	ok, err := match(ctx, pool, day, strings.NewReader(file.String()), &out)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatalf("generated file did not match:\n%s", out.String())
	}
	if want := "matched 1 of 1 lines for 2026-03-01: ok (0 unmatched, 0 missing, 0 mismatched, 0 duplicate)"; !strings.Contains(out.String(), want) {
		t.Errorf("output missing %q:\n%s", want, out.String())
	}

	out.Reset()
	tampered := strings.Replace(file.String(), ",AED,40", ",AED,45", 1)
	ok, err = match(ctx, pool, day, strings.NewReader(tampered), &out)
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatalf("tampered file reported ok:\n%s", out.String())
	}
	for _, want := range []string{
		"mismatched: payment=" + p.ID + " file=AED 45 ledger=AED 40",
		"matched 0 of 1 lines for 2026-03-01: MISMATCH (0 unmatched, 0 missing, 1 mismatched, 0 duplicate)",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output missing %q:\n%s", want, out.String())
		}
	}

	// The day before has no payments, so this day's file is unmatched there.
	out.Reset()
	ok, err = match(ctx, pool, day.AddDate(0, 0, -1), strings.NewReader(file.String()), &out)
	if err != nil {
		t.Fatal(err)
	}
	if ok || !strings.Contains(out.String(), "unmatched: payment="+p.ID) {
		t.Errorf("wrong day reported ok=%v:\n%s", ok, out.String())
	}

	if _, err := match(ctx, pool, day, strings.NewReader("bogus\n"), &out); err == nil {
		t.Error("malformed file matched without an error")
	}
}
