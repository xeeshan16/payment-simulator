package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/xeeshan16/payment-simulator/internal/payment"
	"github.com/xeeshan16/payment-simulator/internal/testutil"
)

func TestRunReportsCleanThenDrift(t *testing.T) {
	t.Parallel()
	pool := testutil.NewDB(t)
	ctx := context.Background()
	svc := payment.NewService(pool, "payments.events")
	alice, err := svc.OpenAccount(ctx, payment.OpenAccountRequest{Owner: "alice", Currency: "AED", OpeningBalance: 100})
	if err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	ok, err := run(ctx, pool, &out)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatalf("clean ledger reported drift:\n%s", out.String())
	}
	if want := "reconciled 2 accounts and 1 journals: ok (0 drifted accounts, 0 unbalanced journals, 0 imbalanced currencies)"; !strings.Contains(out.String(), want) {
		t.Errorf("output missing %q:\n%s", want, out.String())
	}

	if _, err := pool.Exec(ctx, `UPDATE accounts SET balance = balance + 5 WHERE id = $1`, alice.ID); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	ok, err = run(ctx, pool, &out)
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatalf("drifted balance reported ok:\n%s", out.String())
	}
	for _, want := range []string{
		"balance drift: account=" + alice.ID + " kind=customer currency=AED balance=105 ledger=100 diff=+5",
		"reconciled 2 accounts and 1 journals: DRIFT (1 drifted accounts, 0 unbalanced journals, 0 imbalanced currencies)",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output missing %q:\n%s", want, out.String())
		}
	}
}
