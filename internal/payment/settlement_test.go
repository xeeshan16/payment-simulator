package payment_test

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/xeeshan16/payment-simulator/internal/id"
	"github.com/xeeshan16/payment-simulator/internal/payment"
)

var settlementDay = time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

// settledDay makes a day of payments of every kind and moves them to fixed
// times, so the test does not depend on when it runs. It returns the
// payments the day's settlement file should list, in order, and a completed
// payment from the day before.
func settledDay(t *testing.T, svc *payment.Service, pool *pgxpool.Pool) (want []payment.SettlementLine, dayBefore payment.Payment) {
	t.Helper()
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	carol := open(t, svc, "carol", "USD", 500)
	dave := open(t, svc, "dave", "USD", 0)

	pay := func(key, from, to string, amount int64, currency string) payment.Payment {
		t.Helper()
		p, _, err := svc.CreatePayment(ctx, key, payment.CreatePaymentRequest{
			FromAccount: from, ToAccount: to, Amount: amount, Currency: currency,
		})
		if err != nil {
			t.Fatalf("payment %s: %v", key, err)
		}
		return p
	}
	at := func(paymentID string, ts time.Time) {
		t.Helper()
		if _, err := pool.Exec(ctx, `UPDATE payments SET created_at = $2 WHERE id = $1`, paymentID, ts); err != nil {
			t.Fatal(err)
		}
	}

	p1 := pay("pay-1", alice.ID, bob.ID, 300, "AED")
	at(p1.ID, settlementDay.Add(10*time.Hour))
	// A refund is a journal of its own; the payment still settles in full.
	if _, _, err := svc.RefundPayment(ctx, "refund-1", payment.RefundPaymentRequest{PaymentID: p1.ID, Amount: 100}); err != nil {
		t.Fatal(err)
	}
	rejected := pay("pay-2", alice.ID, bob.ID, 5_000, "AED")
	if rejected.Status != payment.StatusRejected {
		t.Fatalf("pay-2 status = %s, want rejected", rejected.Status)
	}
	at(rejected.ID, settlementDay.Add(11*time.Hour))
	captured, _, err := svc.CaptureAuthorization(ctx, authorize(t, svc, "auth-1", alice.ID, bob.ID, 200).ID)
	if err != nil {
		t.Fatal(err)
	}
	at(captured.PaymentID, settlementDay.Add(12*time.Hour))
	authorize(t, svc, "auth-2", alice.ID, bob.ID, 25) // an open hold settles nothing
	p4 := pay("pay-4", carol.ID, dave.ID, 50, "USD")
	at(p4.ID, settlementDay.Add(24*time.Hour-time.Microsecond))

	dayBefore = pay("pay-5", alice.ID, bob.ID, 10, "AED")
	at(dayBefore.ID, settlementDay.Add(-time.Microsecond))
	dayAfter := pay("pay-6", alice.ID, bob.ID, 20, "AED")
	at(dayAfter.ID, settlementDay.Add(24*time.Hour))

	return []payment.SettlementLine{
		{PaymentID: p1.ID, Currency: "AED", Amount: 300},
		{PaymentID: captured.PaymentID, Currency: "AED", Amount: 200},
		{PaymentID: p4.ID, Currency: "USD", Amount: 50},
	}, dayBefore
}

// The generated file lists exactly the day's completed payments, survives a
// round trip through CSV and matches the ledger line for line.
func TestSettlementFileMatchesTheLedger(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	want, _ := settledDay(t, svc, pool)

	// Any time on the day selects the same UTC day.
	lines, err := payment.GenerateSettlement(ctx, pool, settlementDay.Add(15*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(lines) != fmt.Sprint(want) {
		t.Fatalf("settlement lines = %v, want %v", lines, want)
	}

	var buf bytes.Buffer
	if err := payment.WriteSettlementCSV(&buf, lines); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(buf.String(), "payment_id,currency,amount\n"+want[0].PaymentID+",AED,300\n") {
		t.Errorf("settlement file starts:\n%s", buf.String())
	}
	parsed, err := payment.ReadSettlementCSV(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(parsed) != fmt.Sprint(want) {
		t.Fatalf("parsed lines = %v, want %v", parsed, want)
	}

	r, err := payment.MatchSettlement(ctx, pool, settlementDay, parsed)
	if err != nil {
		t.Fatal(err)
	}
	if !r.OK() || r.Lines != 3 || r.Matched != 3 {
		t.Fatalf("report = %+v, want 3 of 3 lines matched", r)
	}
	checkInvariants(t, pool)
}

// A tampered file shows each kind of discrepancy, and a ledger whose journal
// disagrees with its payment shows up as a mismatch against an honest file.
func TestMatchSettlementReportsDiscrepancies(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	want, dayBefore := settledDay(t, svc, pool)
	p1, captured, p4 := want[0], want[1], want[2]

	short := p1
	short.Amount = 299
	unknown := payment.SettlementLine{PaymentID: id.New(), Currency: "AED", Amount: 1}
	otherDay := payment.SettlementLine{PaymentID: dayBefore.ID, Currency: "AED", Amount: 10}
	file := []payment.SettlementLine{short, captured, unknown, captured, otherDay} // p4 left out

	r, err := payment.MatchSettlement(ctx, pool, settlementDay, file)
	if err != nil {
		t.Fatal(err)
	}
	if r.OK() {
		t.Fatal("tampered file reported OK")
	}
	if r.Lines != 5 || r.Matched != 1 {
		t.Errorf("lines = %d, matched = %d, want 5 and 1", r.Lines, r.Matched)
	}
	check := func(what string, got, want any) {
		t.Helper()
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s = %v, want %v", what, got, want)
		}
	}
	check("unmatched", r.Unmatched, []payment.SettlementLine{unknown, otherDay})
	check("missing", r.Missing, []payment.SettlementLine{p4})
	check("mismatched", r.Mismatched, []payment.SettlementMismatch{{File: short, Ledger: p1}})
	check("duplicates", r.Duplicates, []payment.SettlementLine{captured})

	// The ledger is matched, not the payments table: a journal that credited
	// less than its payment says is a mismatch against the generated file.
	if _, err := pool.Exec(ctx, `UPDATE ledger_entries SET amount = amount + 1 WHERE journal_id = $1 AND amount < 0`, p4.PaymentID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE ledger_entries SET amount = amount - 1 WHERE journal_id = $1 AND amount > 0`, p4.PaymentID); err != nil {
		t.Fatal(err)
	}
	lines, err := payment.GenerateSettlement(ctx, pool, settlementDay)
	if err != nil {
		t.Fatal(err)
	}
	r, err = payment.MatchSettlement(ctx, pool, settlementDay, lines)
	if err != nil {
		t.Fatal(err)
	}
	ledgerP4 := p4
	ledgerP4.Amount = 49
	check("mismatched after ledger edit", r.Mismatched, []payment.SettlementMismatch{{File: p4, Ledger: ledgerP4}})
	if r.Matched != 2 || len(r.Unmatched)+len(r.Missing)+len(r.Duplicates) != 0 {
		t.Errorf("report after ledger edit = %+v, want only the p4 mismatch", r)
	}
}

func TestReadSettlementCSVRejectsMalformedFiles(t *testing.T) {
	t.Parallel()
	const pid = "0193f6c2-7d4e-7a00-8000-000000000001"
	tests := []struct {
		name, file, wantErr string
	}{
		{"empty", "", "empty"},
		{"wrong header", "id,currency,amount\n", "header"},
		{"bad id", "payment_id,currency,amount\nnot-an-id,AED,1\n", "line 2: payment_id"},
		{"bad currency", "payment_id,currency,amount\n" + pid + ",AE,1\n", "line 2: currency"},
		{"zero amount", "payment_id,currency,amount\n" + pid + ",AED,0\n", "line 2: amount"},
		{"fractional amount", "payment_id,currency,amount\n" + pid + ",AED,1.50\n", "line 2: amount"},
		{"missing field", "payment_id,currency,amount\n" + pid + ",AED\n", "wrong number of fields"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := payment.ReadSettlementCSV(strings.NewReader(tc.file))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want it to mention %q", err, tc.wantErr)
			}
		})
	}

	// Ids and currencies are normalized, and a header-only file has no lines.
	lines, err := payment.ReadSettlementCSV(strings.NewReader(
		"payment_id,currency,amount\n" + strings.ToUpper(pid) + ", aed ,42\n"))
	if err != nil {
		t.Fatal(err)
	}
	if want := []payment.SettlementLine{{PaymentID: pid, Currency: "AED", Amount: 42}}; fmt.Sprint(lines) != fmt.Sprint(want) {
		t.Errorf("lines = %v, want %v", lines, want)
	}
	lines, err = payment.ReadSettlementCSV(strings.NewReader("payment_id,currency,amount\n"))
	if err != nil || len(lines) != 0 {
		t.Errorf("header-only file = %v, %v; want no lines", lines, err)
	}
}
