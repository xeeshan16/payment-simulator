package payment

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// BalanceDrift is an account whose cached balance differs from the sum of
// its ledger entries.
type BalanceDrift struct {
	AccountID string
	Currency  string
	Kind      string
	Balance   int64 // the cached accounts.balance
	Ledger    int64 // the balance recomputed from ledger_entries
}

// Diff is how far the cached balance is off: positive when it is too high.
func (d BalanceDrift) Diff() int64 { return d.Balance - d.Ledger }

// UnbalancedJournal is a journal whose entries do not sum to zero.
type UnbalancedJournal struct {
	JournalID string
	Sum       int64
}

// CurrencyImbalance is a currency whose ledger entries do not sum to zero,
// which a journal mixing currencies can cause even when it balances.
type CurrencyImbalance struct {
	Currency string
	Sum      int64
}

// LedgerReport is the outcome of ReconcileLedger. Every list is empty when
// the ledger and the cached balances agree.
type LedgerReport struct {
	Accounts           int
	Journals           int
	Drifts             []BalanceDrift
	UnbalancedJournals []UnbalancedJournal
	Currencies         []CurrencyImbalance
}

// OK reports whether no drift or imbalance was found.
func (r LedgerReport) OK() bool {
	return len(r.Drifts) == 0 && len(r.UnbalancedJournals) == 0 && len(r.Currencies) == 0
}

// ReconcileLedger recomputes every account balance from the ledger, the
// source of truth, and reports accounts whose cached balance has drifted,
// journals that do not balance and currencies whose entries do not sum to
// zero. It only reads, and it reads one repeatable-read snapshot, so a
// payment committing mid-run cannot show up as drift: balances and entries
// are always written in the same transaction.
func ReconcileLedger(ctx context.Context, pool *pgxpool.Pool) (LedgerReport, error) {
	var r LedgerReport
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx,
			`SELECT (SELECT count(*) FROM accounts), (SELECT count(DISTINCT journal_id) FROM ledger_entries)`,
		).Scan(&r.Accounts, &r.Journals); err != nil {
			return fmt.Errorf("count accounts and journals: %w", err)
		}

		rows, err := tx.Query(ctx,
			`SELECT a.id, a.currency, a.kind, a.balance, COALESCE(l.total, 0)
			 FROM accounts a
			 LEFT JOIN (SELECT account_id, sum(amount)::bigint AS total
			            FROM ledger_entries GROUP BY account_id) l ON l.account_id = a.id
			 WHERE a.balance <> COALESCE(l.total, 0)
			 ORDER BY a.id`)
		if err != nil {
			return fmt.Errorf("recompute balances: %w", err)
		}
		r.Drifts, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (BalanceDrift, error) {
			var d BalanceDrift
			err := row.Scan(&d.AccountID, &d.Currency, &d.Kind, &d.Balance, &d.Ledger)
			return d, err
		})
		if err != nil {
			return fmt.Errorf("recompute balances: %w", err)
		}

		rows, err = tx.Query(ctx,
			`SELECT journal_id, sum(amount)::bigint FROM ledger_entries
			 GROUP BY journal_id HAVING sum(amount) <> 0
			 ORDER BY journal_id`)
		if err != nil {
			return fmt.Errorf("check journals: %w", err)
		}
		r.UnbalancedJournals, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (UnbalancedJournal, error) {
			var j UnbalancedJournal
			err := row.Scan(&j.JournalID, &j.Sum)
			return j, err
		})
		if err != nil {
			return fmt.Errorf("check journals: %w", err)
		}

		rows, err = tx.Query(ctx,
			`SELECT a.currency, sum(e.amount)::bigint FROM ledger_entries e
			 JOIN accounts a ON a.id = e.account_id
			 GROUP BY a.currency HAVING sum(e.amount) <> 0
			 ORDER BY a.currency`)
		if err != nil {
			return fmt.Errorf("check currencies: %w", err)
		}
		r.Currencies, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (CurrencyImbalance, error) {
			var c CurrencyImbalance
			err := row.Scan(&c.Currency, &c.Sum)
			return c, err
		})
		if err != nil {
			return fmt.Errorf("check currencies: %w", err)
		}
		return nil
	})
	if err != nil {
		return LedgerReport{}, err
	}
	return r, nil
}
