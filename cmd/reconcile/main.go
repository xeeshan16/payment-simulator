// Command reconcile recomputes every account balance from the ledger and
// reports drift: accounts whose cached balance differs from their entries,
// journals that do not sum to zero, and currencies whose entries do not sum
// to zero. It only reads, so it is safe to run against a live database. It
// exits 1 when it finds drift, so it can run as a scheduled check.
//
//	PAYSIM_DATABASE_URL=postgres://... reconcile
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/xeeshan16/payment-simulator/internal/db"
	"github.com/xeeshan16/payment-simulator/internal/payment"
)

func main() {
	var (
		databaseURL = flag.String("database-url", os.Getenv("PAYSIM_DATABASE_URL"), "Postgres URL (default $PAYSIM_DATABASE_URL)")
		timeout     = flag.Duration("timeout", time.Minute, "give up after this long")
	)
	flag.Parse()
	if *databaseURL == "" {
		fmt.Fprintln(os.Stderr, "reconcile: -database-url or PAYSIM_DATABASE_URL is required")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	pool, err := db.Open(ctx, *databaseURL)
	if err != nil {
		fmt.Fprintln(os.Stderr, "reconcile:", err)
		os.Exit(1)
	}
	defer pool.Close()

	ok, err := run(ctx, pool, os.Stdout)
	if err != nil {
		fmt.Fprintln(os.Stderr, "reconcile:", err)
		os.Exit(1)
	}
	if !ok {
		os.Exit(1)
	}
}

// run reconciles and writes a report to w, one line per finding and a
// summary. It returns false when the ledger and the balances disagree.
func run(ctx context.Context, pool *pgxpool.Pool, w io.Writer) (bool, error) {
	r, err := payment.ReconcileLedger(ctx, pool)
	if err != nil {
		return false, err
	}
	for _, d := range r.Drifts {
		fmt.Fprintf(w, "balance drift: account=%s kind=%s currency=%s balance=%d ledger=%d diff=%+d\n",
			d.AccountID, d.Kind, d.Currency, d.Balance, d.Ledger, d.Diff())
	}
	for _, j := range r.UnbalancedJournals {
		fmt.Fprintf(w, "unbalanced journal: journal=%s sum=%+d\n", j.JournalID, j.Sum)
	}
	for _, c := range r.Currencies {
		fmt.Fprintf(w, "currency imbalance: currency=%s sum=%+d\n", c.Currency, c.Sum)
	}
	verdict := "ok"
	if !r.OK() {
		verdict = "DRIFT"
	}
	fmt.Fprintf(w, "reconciled %d accounts and %d journals: %s (%d drifted accounts, %d unbalanced journals, %d imbalanced currencies)\n",
		r.Accounts, r.Journals, verdict, len(r.Drifts), len(r.UnbalancedJournals), len(r.Currencies))
	return r.OK(), nil
}
