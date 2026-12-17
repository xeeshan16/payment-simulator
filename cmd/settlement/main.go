// Command settlement simulates a payment processor's daily settlement file
// and matches one against the ledger.
//
// generate writes the file for a UTC day: one payment_id,currency,amount line
// for every payment completed that day, taken from the payments table. match
// reads a file and compares it with what the ledger journalled for that
// day's completed payments, reporting lines the ledger has no payment for,
// payments the file leaves out, lines whose currency or amount differ, and
// repeated lines. It exits 1 when it finds any, so it can run as a scheduled
// check. Both only read the database.
//
//	settlement generate -day 2026-12-16 > settlement-2026-12-16.csv
//	settlement match -day 2026-12-16 -file settlement-2026-12-16.csv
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

const dayLayout = "2006-01-02"

const usage = `usage:
  settlement generate [-day YYYY-MM-DD] [-out FILE]
  settlement match    [-day YYYY-MM-DD] -file FILE

The day is a UTC calendar day and defaults to yesterday.
`

func main() {
	if len(os.Args) < 2 || (os.Args[1] != "generate" && os.Args[1] != "match") {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	cmd := os.Args[1]
	fs := flag.NewFlagSet("settlement "+cmd, flag.ExitOnError)
	var (
		databaseURL = fs.String("database-url", os.Getenv("PAYSIM_DATABASE_URL"), "Postgres URL (default $PAYSIM_DATABASE_URL)")
		dayFlag     = fs.String("day", time.Now().UTC().AddDate(0, 0, -1).Format(dayLayout), "UTC day to settle, YYYY-MM-DD")
		timeout     = fs.Duration("timeout", time.Minute, "give up after this long")
		out         = fs.String("out", "", "generate: write the file here instead of stdout")
		file        = fs.String("file", "", "match: settlement file to match")
	)
	fs.Parse(os.Args[2:])
	day, err := time.Parse(dayLayout, *dayFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "settlement: -day %q is not YYYY-MM-DD\n", *dayFlag)
		os.Exit(2)
	}
	if *databaseURL == "" {
		fmt.Fprintln(os.Stderr, "settlement: -database-url or PAYSIM_DATABASE_URL is required")
		os.Exit(2)
	}
	if cmd == "match" && *file == "" {
		fmt.Fprintln(os.Stderr, "settlement: match needs -file")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	pool, err := db.Open(ctx, *databaseURL)
	if err != nil {
		fmt.Fprintln(os.Stderr, "settlement:", err)
		os.Exit(1)
	}
	defer pool.Close()

	ok := true
	switch cmd {
	case "generate":
		err = generateTo(ctx, pool, day, *out)
	case "match":
		ok, err = matchFile(ctx, pool, day, *file)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "settlement:", err)
		os.Exit(1)
	}
	if !ok {
		os.Exit(1)
	}
}

func generateTo(ctx context.Context, pool *pgxpool.Pool, day time.Time, path string) error {
	if path == "" {
		return generate(ctx, pool, day, os.Stdout)
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if err := generate(ctx, pool, day, f); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func matchFile(ctx context.Context, pool *pgxpool.Pool, day time.Time, path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	return match(ctx, pool, day, f, os.Stdout)
}

// generate writes the settlement file for day to w.
func generate(ctx context.Context, pool *pgxpool.Pool, day time.Time, w io.Writer) error {
	lines, err := payment.GenerateSettlement(ctx, pool, day)
	if err != nil {
		return err
	}
	return payment.WriteSettlementCSV(w, lines)
}

// match reads a settlement file for day from r and writes a report to w,
// one line per finding and a summary. It returns false when the file and
// the ledger disagree.
func match(ctx context.Context, pool *pgxpool.Pool, day time.Time, r io.Reader, w io.Writer) (bool, error) {
	lines, err := payment.ReadSettlementCSV(r)
	if err != nil {
		return false, err
	}
	rep, err := payment.MatchSettlement(ctx, pool, day, lines)
	if err != nil {
		return false, err
	}
	for _, l := range rep.Unmatched {
		fmt.Fprintf(w, "unmatched: payment=%s currency=%s amount=%d (no completed payment in the ledger that day)\n",
			l.PaymentID, l.Currency, l.Amount)
	}
	for _, l := range rep.Missing {
		fmt.Fprintf(w, "missing: payment=%s currency=%s amount=%d (in the ledger, not in the file)\n",
			l.PaymentID, l.Currency, l.Amount)
	}
	for _, m := range rep.Mismatched {
		fmt.Fprintf(w, "mismatched: payment=%s file=%s %d ledger=%s %d\n",
			m.File.PaymentID, m.File.Currency, m.File.Amount, m.Ledger.Currency, m.Ledger.Amount)
	}
	for _, l := range rep.Duplicates {
		fmt.Fprintf(w, "duplicate: payment=%s currency=%s amount=%d\n", l.PaymentID, l.Currency, l.Amount)
	}
	verdict := "ok"
	if !rep.OK() {
		verdict = "MISMATCH"
	}
	fmt.Fprintf(w, "matched %d of %d lines for %s: %s (%d unmatched, %d missing, %d mismatched, %d duplicate)\n",
		rep.Matched, rep.Lines, day.UTC().Format(dayLayout), verdict,
		len(rep.Unmatched), len(rep.Missing), len(rep.Mismatched), len(rep.Duplicates))
	return rep.OK(), nil
}
