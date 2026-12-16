package payment_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/xeeshan16/payment-simulator/internal/id"
	"github.com/xeeshan16/payment-simulator/internal/payment"
)

// Every kind of journal the service writes (opening balances, payments,
// refunds, holds, captures and voids) leaves the ledger reconciled.
func TestReconcileLedgerCleanAfterEveryJournalKind(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	open(t, svc, "carol", "USD", 500)

	p, _, err := svc.CreatePayment(ctx, "pay-1", payment.CreatePaymentRequest{
		FromAccount: alice.ID, ToAccount: bob.ID, Amount: 300, Currency: "AED",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := svc.RefundPayment(ctx, "refund-1", payment.RefundPaymentRequest{PaymentID: p.ID, Amount: 100}); err != nil {
		t.Fatal(err)
	}
	captured := authorize(t, svc, "auth-1", alice.ID, bob.ID, 200)
	if _, _, err := svc.CaptureAuthorization(ctx, captured.ID); err != nil {
		t.Fatal(err)
	}
	voided := authorize(t, svc, "auth-2", alice.ID, bob.ID, 50)
	if _, _, err := svc.VoidAuthorization(ctx, voided.ID); err != nil {
		t.Fatal(err)
	}
	authorize(t, svc, "auth-3", alice.ID, bob.ID, 25) // still held

	r, err := payment.ReconcileLedger(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if !r.OK() {
		t.Fatalf("clean ledger reported drift: %+v", r)
	}
	// alice, bob, carol, the AED and USD funding accounts, the AED holding account.
	if r.Accounts != 6 {
		t.Errorf("Accounts = %d, want 6", r.Accounts)
	}
	if r.Journals == 0 {
		t.Error("Journals = 0, want the journals written above")
	}
	checkInvariants(t, pool)
}

// Tampering with cached balances or the ledger shows up as drift, an
// unbalanced journal and per-currency imbalances, each with its amount.
func TestReconcileLedgerReportsDrift(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	carol := open(t, svc, "carol", "USD", 100)
	if _, _, err := svc.CreatePayment(ctx, "pay-1", payment.CreatePaymentRequest{
		FromAccount: alice.ID, ToAccount: bob.ID, Amount: 300, Currency: "AED",
	}); err != nil {
		t.Fatal(err)
	}

	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("tamper: %v", err)
		}
	}
	// A cached balance updated without a ledger entry.
	exec(`UPDATE accounts SET balance = balance + 5 WHERE id = $1`, bob.ID)
	// A ledger entry whose journal has no other side.
	lone := id.New()
	exec(`INSERT INTO ledger_entries (journal_id, account_id, amount) VALUES ($1, $2, 7)`, lone, alice.ID)
	// A journal that balances but moves money between currencies, with the
	// cached balances updated to match so only the currencies disagree.
	mixed := id.New()
	exec(`INSERT INTO ledger_entries (journal_id, account_id, amount) VALUES ($1, $2, 10), ($1, $3, -10)`,
		mixed, alice.ID, carol.ID)
	exec(`UPDATE accounts SET balance = balance + 10 WHERE id = $1`, alice.ID)
	exec(`UPDATE accounts SET balance = balance - 10 WHERE id = $1`, carol.ID)

	r, err := payment.ReconcileLedger(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if r.OK() {
		t.Fatal("tampered ledger reported OK")
	}

	drifts := map[string]payment.BalanceDrift{}
	for _, d := range r.Drifts {
		drifts[d.AccountID] = d
	}
	if len(drifts) != 2 {
		t.Fatalf("drifts = %+v, want bob and alice", r.Drifts)
	}
	if d := drifts[bob.ID]; d.Balance != 305 || d.Ledger != 300 || d.Diff() != 5 || d.Currency != "AED" || d.Kind != "customer" {
		t.Errorf("bob drift = %+v (diff %d), want balance 305, ledger 300, diff 5", d, d.Diff())
	}
	if d := drifts[alice.ID]; d.Balance != 710 || d.Ledger != 717 || d.Diff() != -7 {
		t.Errorf("alice drift = %+v (diff %d), want balance 710, ledger 717, diff -7", d, d.Diff())
	}

	if got, want := fmt.Sprint(r.UnbalancedJournals), fmt.Sprint([]payment.UnbalancedJournal{{JournalID: lone, Sum: 7}}); got != want {
		t.Errorf("unbalanced journals = %s, want %s", got, want)
	}
	want := []payment.CurrencyImbalance{{Currency: "AED", Sum: 17}, {Currency: "USD", Sum: -10}}
	if got := fmt.Sprint(r.Currencies); got != fmt.Sprint(want) {
		t.Errorf("currencies = %s, want %s", got, fmt.Sprint(want))
	}
}
