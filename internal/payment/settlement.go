package payment

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/xeeshan16/payment-simulator/internal/id"
)

// SettlementLine is one line of a settlement file: a payment the processor
// says it settled, for Amount minor units in Currency.
type SettlementLine struct {
	PaymentID string
	Currency  string
	Amount    int64
}

// SettlementMismatch is a payment found in both the settlement file and the
// ledger whose currency or amount differ.
type SettlementMismatch struct {
	File   SettlementLine
	Ledger SettlementLine
}

// SettlementReport is the outcome of matching a settlement file against the
// ledger for one day. Every list is empty when the two agree.
type SettlementReport struct {
	Lines   int // lines in the file
	Matched int // lines whose payment, currency and amount the ledger agrees with
	// Unmatched lines name a payment the ledger has no completed journal for
	// on that day.
	Unmatched []SettlementLine
	// Missing lines are completed payments in the ledger that the file
	// does not mention.
	Missing    []SettlementLine
	Mismatched []SettlementMismatch
	// Duplicates repeat a payment already in the file; the first occurrence
	// is matched, the repeats are listed here.
	Duplicates []SettlementLine
}

// OK reports whether every line matched and nothing is missing.
func (r SettlementReport) OK() bool {
	return len(r.Unmatched) == 0 && len(r.Missing) == 0 && len(r.Mismatched) == 0 && len(r.Duplicates) == 0
}

// settlementWindow is the UTC calendar day containing day.
func settlementWindow(day time.Time) (start, end time.Time) {
	y, m, d := day.UTC().Date()
	start = time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	return start, start.AddDate(0, 0, 1)
}

// GenerateSettlement simulates the processor's settlement file for one UTC
// day: a line for every payment recorded as completed that day, in the order
// they were made. It reads the payments table, not the ledger, so matching
// the file against the ledger compares two independent records. Rejected
// payments moved no money and are left out; captured authorizations appear
// as the payments their captures created.
func GenerateSettlement(ctx context.Context, pool *pgxpool.Pool, day time.Time) ([]SettlementLine, error) {
	start, end := settlementWindow(day)
	rows, err := pool.Query(ctx,
		`SELECT id, currency, amount FROM payments
		 WHERE status = 'completed' AND created_at >= $1 AND created_at < $2
		 ORDER BY created_at, id`, start, end)
	if err != nil {
		return nil, fmt.Errorf("generate settlement: %w", err)
	}
	lines, err := pgx.CollectRows(rows, scanSettlementLine)
	if err != nil {
		return nil, fmt.Errorf("generate settlement: %w", err)
	}
	return lines, nil
}

// MatchSettlement matches a settlement file for one UTC day against the
// ledger: for each payment completed that day, the amount its journal
// credited and the currency of the credited account. It only reads.
func MatchSettlement(ctx context.Context, pool *pgxpool.Pool, day time.Time, file []SettlementLine) (SettlementReport, error) {
	start, end := settlementWindow(day)
	rows, err := pool.Query(ctx,
		`SELECT p.id, min(a.currency), sum(e.amount)::bigint
		 FROM payments p
		 JOIN ledger_entries e ON e.journal_id = p.id AND e.amount > 0
		 JOIN accounts a ON a.id = e.account_id
		 WHERE p.status = 'completed' AND p.created_at >= $1 AND p.created_at < $2
		 GROUP BY p.id, p.created_at
		 ORDER BY p.created_at, p.id`, start, end)
	if err != nil {
		return SettlementReport{}, fmt.Errorf("read ledger: %w", err)
	}
	ledger, err := pgx.CollectRows(rows, scanSettlementLine)
	if err != nil {
		return SettlementReport{}, fmt.Errorf("read ledger: %w", err)
	}
	return MatchSettlementLines(file, ledger), nil
}

func scanSettlementLine(row pgx.CollectableRow) (SettlementLine, error) {
	var l SettlementLine
	err := row.Scan(&l.PaymentID, &l.Currency, &l.Amount)
	return l, err
}

// MatchSettlementLines matches file lines against ledger lines by payment
// id. Unmatched, Mismatched and Duplicates follow the file's order, Missing
// the ledger's.
func MatchSettlementLines(file, ledger []SettlementLine) SettlementReport {
	r := SettlementReport{Lines: len(file)}
	byID := make(map[string]SettlementLine, len(ledger))
	for _, l := range ledger {
		byID[l.PaymentID] = l
	}
	seen := make(map[string]bool, len(file))
	for _, f := range file {
		if seen[f.PaymentID] {
			r.Duplicates = append(r.Duplicates, f)
			continue
		}
		seen[f.PaymentID] = true
		l, ok := byID[f.PaymentID]
		switch {
		case !ok:
			r.Unmatched = append(r.Unmatched, f)
		case l != f:
			r.Mismatched = append(r.Mismatched, SettlementMismatch{File: f, Ledger: l})
		default:
			r.Matched++
		}
	}
	for _, l := range ledger {
		if !seen[l.PaymentID] {
			r.Missing = append(r.Missing, l)
		}
	}
	return r
}

var settlementHeader = []string{"payment_id", "currency", "amount"}

// WriteSettlementCSV writes a settlement file: a header line, then one
// payment_id,currency,amount line per payment, amounts in minor units.
func WriteSettlementCSV(w io.Writer, lines []SettlementLine) error {
	cw := csv.NewWriter(w)
	if err := cw.Write(settlementHeader); err != nil {
		return err
	}
	for _, l := range lines {
		if err := cw.Write([]string{l.PaymentID, l.Currency, strconv.FormatInt(l.Amount, 10)}); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

// ReadSettlementCSV parses a settlement file written by WriteSettlementCSV.
// It rejects the whole file on the first malformed line, naming the line,
// rather than matching part of it.
func ReadSettlementCSV(r io.Reader) ([]SettlementLine, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = len(settlementHeader)
	header, err := cr.Read()
	if errors.Is(err, io.EOF) {
		return nil, errors.New("settlement file is empty: want a header line")
	}
	if err != nil {
		return nil, fmt.Errorf("settlement file: %w", err)
	}
	if strings.Join(header, ",") != strings.Join(settlementHeader, ",") {
		return nil, fmt.Errorf("settlement file: header is %q, want %q",
			strings.Join(header, ","), strings.Join(settlementHeader, ","))
	}
	var lines []SettlementLine
	for {
		rec, err := cr.Read()
		if errors.Is(err, io.EOF) {
			return lines, nil
		}
		if err != nil {
			return nil, fmt.Errorf("settlement file: %w", err)
		}
		line, _ := cr.FieldPos(0)
		l := SettlementLine{
			PaymentID: strings.ToLower(strings.TrimSpace(rec[0])),
			Currency:  strings.ToUpper(strings.TrimSpace(rec[1])),
		}
		if !id.Valid(l.PaymentID) {
			return nil, fmt.Errorf("settlement file line %d: payment_id %q is not a valid id", line, rec[0])
		}
		if !validCurrency(l.Currency) {
			return nil, fmt.Errorf("settlement file line %d: currency %q is not a three-letter ISO 4217 code", line, rec[1])
		}
		l.Amount, err = strconv.ParseInt(strings.TrimSpace(rec[2]), 10, 64)
		if err != nil || l.Amount <= 0 {
			return nil, fmt.Errorf("settlement file line %d: amount %q is not a positive whole number of minor units", line, rec[2])
		}
		lines = append(lines, l)
	}
}
