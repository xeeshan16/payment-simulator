package payment

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/xeeshan16/payment-simulator/internal/id"
	"github.com/xeeshan16/payment-simulator/internal/tracectx"
)

// MaxIdempotencyKeyLen bounds the Idempotency-Key header.
const MaxIdempotencyKeyLen = 255

// IdempotencyKeyTTL is how long a key stays bound to its first request. A
// retry within the window replays the stored response; once the window has
// passed the key is expired and a request using it is processed as new.
const IdempotencyKeyTTL = 24 * time.Hour

// DefaultKeyWaitTimeout bounds how long a request waits for a concurrent
// request holding the same idempotency key before giving up with
// ErrIdempotencyKeyInProgress.
const DefaultKeyWaitTimeout = 5 * time.Second

// lockNotAvailable is the SQLSTATE Postgres reports when lock_timeout expires.
const lockNotAvailable = "55P03"

// Service implements the payment use cases on top of Postgres.
type Service struct {
	pool    *pgxpool.Pool
	topic   string
	keyWait time.Duration
}

// NewService returns a Service that writes outbox events for topic.
func NewService(pool *pgxpool.Pool, topic string) *Service {
	return &Service{pool: pool, topic: topic, keyWait: DefaultKeyWaitTimeout}
}

// SetKeyWaitTimeout changes how long CreatePayment waits for a concurrent
// request holding the same idempotency key. Zero waits indefinitely. It must
// be called before the service handles requests.
func (s *Service) SetKeyWaitTimeout(d time.Duration) {
	s.keyWait = d
}

// OpenAccount creates a customer account. A non-zero opening balance is
// journalled against the currency's funding account, so money is never
// created without a matching entry.
func (s *Service) OpenAccount(ctx context.Context, req OpenAccountRequest) (Account, error) {
	if err := req.normalize(); err != nil {
		return Account{}, err
	}
	acc := Account{ID: id.New(), Owner: req.Owner, Currency: req.Currency, Balance: req.OpeningBalance}

	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx,
			`INSERT INTO accounts (id, owner, currency, balance) VALUES ($1, $2, $3, $4) RETURNING created_at`,
			acc.ID, acc.Owner, acc.Currency, acc.Balance,
		).Scan(&acc.CreatedAt); err != nil {
			return fmt.Errorf("insert account: %w", err)
		}
		if req.OpeningBalance == 0 {
			return nil
		}
		fundingID, err := lockFundingAccount(ctx, tx, acc.Currency)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE accounts SET balance = balance - $1 WHERE id = $2`, req.OpeningBalance, fundingID,
		); err != nil {
			return fmt.Errorf("debit funding account: %w", err)
		}
		return insertJournal(ctx, tx, id.New(), fundingID, acc.ID, req.OpeningBalance)
	})
	if err != nil {
		return Account{}, err
	}
	return acc, nil
}

// CreatePayment transfers money between two accounts exactly once per
// idempotency key.
//
// The key is claimed with INSERT ... ON CONFLICT DO NOTHING inside the same
// transaction as the transfer. A concurrent request with the same key blocks
// on that insert until the first transaction finishes; if it committed, the
// second request sees the stored response and returns it (replayed=true); if
// it rolled back, the second request claims the key and does the work itself.
// Either way exactly one payment exists per key.
//
// A key older than IdempotencyKeyTTL is expired: the insert's ON CONFLICT
// clause takes it over for the new request, under the same row lock, so
// concurrent requests still resolve to one payment. The payment made under
// the expired key is untouched.
//
// The wait on a concurrent request is bounded by a lock_timeout scoped to the
// claim statement. If it expires, CreatePayment returns
// ErrIdempotencyKeyInProgress and nothing is written, so the client can retry
// later with the same key. Account row locks taken afterwards are not affected.
func (s *Service) CreatePayment(ctx context.Context, key string, req CreatePaymentRequest) (p Payment, replayed bool, err error) {
	if key == "" || len(key) > MaxIdempotencyKeyLen {
		return Payment{}, false, invalid("Idempotency-Key header is required (1-%d characters)", MaxIdempotencyKeyLen)
	}
	if err := req.normalize(); err != nil {
		return Payment{}, false, err
	}
	hash := requestHash(req)

	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		claimed, err := s.claimKey(ctx, tx, key, hash)
		if err != nil {
			return err
		}
		if !claimed {
			body, err := loadStoredResponse(ctx, tx, key, hash)
			if err != nil {
				return err
			}
			if err := json.Unmarshal(body, &p); err != nil {
				return fmt.Errorf("decode stored response: %w", err)
			}
			replayed = true
			return nil
		}

		p, err = s.transfer(ctx, tx, req)
		if err != nil {
			return err
		}
		body, err := json.Marshal(p)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx,
			`UPDATE idempotency_keys SET payment_id = $2, response_body = $3 WHERE key = $1`,
			key, p.ID, body)
		return err
	})
	if err != nil {
		return Payment{}, false, err
	}
	return p, replayed, nil
}

// lockTimeout formats d as a lock_timeout value, rounding sub-millisecond
// durations up so a positive timeout never becomes 0 (wait forever).
func lockTimeout(d time.Duration) string {
	ms := d.Milliseconds()
	if ms < 1 {
		ms = 1
	}
	return fmt.Sprintf("%dms", ms)
}

// claimKey binds key to the request hash inside tx, taking over the key if it
// has expired. It reports false when the key is already bound to a decided
// request within its TTL; the caller then replays the stored response. The
// wait on a concurrent holder of the key is bounded by the key wait timeout,
// and the bound is lifted again once the key is claimed.
func (s *Service) claimKey(ctx context.Context, tx pgx.Tx, key, hash string) (bool, error) {
	if s.keyWait > 0 {
		if _, err := tx.Exec(ctx,
			`SELECT set_config('lock_timeout', $1, true)`, lockTimeout(s.keyWait),
		); err != nil {
			return false, fmt.Errorf("set key wait timeout: %w", err)
		}
	}
	tag, err := tx.Exec(ctx,
		`INSERT INTO idempotency_keys (key, request_hash) VALUES ($1, $2)
		 ON CONFLICT (key) DO UPDATE
		 SET request_hash = EXCLUDED.request_hash, payment_id = NULL, refund_id = NULL,
		     authorization_id = NULL, response_body = NULL, created_at = now()
		 WHERE idempotency_keys.created_at < now() - make_interval(secs => $3)`,
		key, hash, IdempotencyKeyTTL.Seconds())
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == lockNotAvailable {
			return false, ErrIdempotencyKeyInProgress
		}
		return false, fmt.Errorf("claim idempotency key: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	if s.keyWait > 0 {
		// Only the key claim is bounded: a busy account is not a
		// duplicate request, so its row locks are waited for as before.
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout TO DEFAULT`); err != nil {
			return false, fmt.Errorf("reset lock timeout: %w", err)
		}
	}
	return true, nil
}

// loadStoredResponse returns the response stored on a key that is already
// bound, or ErrIdempotencyKeyReused if it was bound to a different request.
func loadStoredResponse(ctx context.Context, tx pgx.Tx, key, hash string) ([]byte, error) {
	var storedHash string
	var body []byte
	if err := tx.QueryRow(ctx,
		`SELECT request_hash, response_body FROM idempotency_keys WHERE key = $1`, key,
	).Scan(&storedHash, &body); err != nil {
		return nil, fmt.Errorf("load idempotency key: %w", err)
	}
	if storedHash != hash {
		return nil, ErrIdempotencyKeyReused
	}
	if body == nil {
		// The key and its response are written in one transaction, so a
		// committed key without a response means the data was edited by hand.
		return nil, fmt.Errorf("idempotency key %q has no stored response", key)
	}
	return body, nil
}

// transfer locks both accounts in a fixed order (by id) so two opposite
// transfers between the same pair of accounts cannot deadlock, then either
// moves the money or records a rejection. Both outcomes get an outbox event.
func (s *Service) transfer(ctx context.Context, tx pgx.Tx, req CreatePaymentRequest) (Payment, error) {
	balances, err := lockCustomerAccounts(ctx, tx, req.FromAccount, req.ToAccount, req.Currency)
	if err != nil {
		return Payment{}, err
	}

	p := Payment{
		ID:          id.New(),
		FromAccount: req.FromAccount,
		ToAccount:   req.ToAccount,
		Amount:      req.Amount,
		Currency:    req.Currency,
		Reference:   req.Reference,
		Status:      StatusCompleted,
	}
	if balances[req.FromAccount] < req.Amount {
		p.Status = StatusRejected
		p.FailureReason = ReasonInsufficientFunds
	} else {
		if _, err := tx.Exec(ctx,
			`UPDATE accounts SET balance = balance - $2 WHERE id = $1`, req.FromAccount, req.Amount,
		); err != nil {
			return Payment{}, fmt.Errorf("debit: %w", err)
		}
		if _, err := tx.Exec(ctx,
			`UPDATE accounts SET balance = balance + $2 WHERE id = $1`, req.ToAccount, req.Amount,
		); err != nil {
			return Payment{}, fmt.Errorf("credit: %w", err)
		}
	}

	var reason *string
	if p.FailureReason != "" {
		reason = &p.FailureReason
	}
	if err := tx.QueryRow(ctx,
		`INSERT INTO payments (id, from_account, to_account, amount, currency, reference, status, failure_reason)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING created_at`,
		p.ID, p.FromAccount, p.ToAccount, p.Amount, p.Currency, p.Reference, string(p.Status), reason,
	).Scan(&p.CreatedAt); err != nil {
		return Payment{}, fmt.Errorf("insert payment: %w", err)
	}

	if p.Status == StatusCompleted {
		if err := insertJournal(ctx, tx, p.ID, p.FromAccount, p.ToAccount, p.Amount); err != nil {
			return Payment{}, err
		}
	}
	if err := s.enqueue(ctx, tx, p); err != nil {
		return Payment{}, err
	}
	return p, nil
}

// lockCustomerAccounts locks two customer accounts in a fixed order (by id),
// checks that both hold currency, and returns their balances by id.
func lockCustomerAccounts(ctx context.Context, tx pgx.Tx, from, to, currency string) (map[string]int64, error) {
	ids := []string{from, to}
	if ids[1] < ids[0] {
		ids[0], ids[1] = ids[1], ids[0]
	}
	balances := make(map[string]int64, 2)
	for _, accountID := range ids {
		var accCurrency string
		var balance int64
		err := tx.QueryRow(ctx,
			`SELECT currency, balance FROM accounts WHERE id = $1 AND kind = 'customer' FOR UPDATE`, accountID,
		).Scan(&accCurrency, &balance)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: account %s", ErrNotFound, accountID)
		}
		if err != nil {
			return nil, fmt.Errorf("lock account: %w", err)
		}
		if accCurrency != currency {
			return nil, fmt.Errorf("%w: account %s holds %s", ErrCurrencyMismatch, accountID, accCurrency)
		}
		balances[accountID] = balance
	}
	return balances, nil
}

func (s *Service) enqueue(ctx context.Context, tx pgx.Tx, p Payment) error {
	ev := Event{EventID: id.New(), Type: EventPaymentCompleted, OccurredAt: p.CreatedAt, Payment: p}
	if p.Status == StatusRejected {
		ev.Type = EventPaymentRejected
	}
	// Keyed by payment id: every event for one payment lands on the same
	// partition, so consumers see a payment's events in order.
	return s.insertEvent(ctx, tx, p.ID, ev)
}

// insertEvent writes ev to the outbox under key, with the trace context of the
// request that caused it, if any.
func (s *Service) insertEvent(ctx context.Context, tx pgx.Tx, key string, ev Event) error {
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO outbox_events (event_id, topic, msg_key, payload, traceparent)
		 VALUES ($1, $2, $3, $4, NULLIF($5, ''))`,
		ev.EventID, s.topic, key, payload, tracectx.FromContext(ctx).String())
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}

// insertJournal writes a balanced pair of entries: debit `from`, credit `to`.
func insertJournal(ctx context.Context, tx pgx.Tx, journalID, from, to string, amount int64) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO ledger_entries (journal_id, account_id, amount) VALUES ($1, $2, $3), ($1, $4, $5)`,
		journalID, from, -amount, to, amount)
	if err != nil {
		return fmt.Errorf("insert ledger entries: %w", err)
	}
	return nil
}

// lockFundingAccount returns the funding account for currency, creating it
// on first use, and holds its row lock until the transaction ends.
func lockFundingAccount(ctx context.Context, tx pgx.Tx, currency string) (string, error) {
	if _, err := tx.Exec(ctx,
		`INSERT INTO accounts (id, owner, currency, kind) VALUES ($1, 'system', $2, 'funding')
		 ON CONFLICT (currency) WHERE kind = 'funding' DO NOTHING`,
		id.New(), currency,
	); err != nil {
		return "", fmt.Errorf("ensure funding account: %w", err)
	}
	var fundingID string
	if err := tx.QueryRow(ctx,
		`SELECT id FROM accounts WHERE kind = 'funding' AND currency = $1 FOR UPDATE`, currency,
	).Scan(&fundingID); err != nil {
		return "", fmt.Errorf("lock funding account: %w", err)
	}
	return fundingID, nil
}

// GetPayment returns a payment by id.
func (s *Service) GetPayment(ctx context.Context, paymentID string) (Payment, error) {
	if !id.Valid(paymentID) {
		return Payment{}, ErrNotFound
	}
	var p Payment
	var status string
	var reason *string
	err := s.pool.QueryRow(ctx,
		`SELECT id, from_account, to_account, amount, currency, reference, status, failure_reason, created_at
		 FROM payments WHERE id = $1`, paymentID,
	).Scan(&p.ID, &p.FromAccount, &p.ToAccount, &p.Amount, &p.Currency, &p.Reference, &status, &reason, &p.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Payment{}, ErrNotFound
	}
	if err != nil {
		return Payment{}, err
	}
	p.Status = Status(status)
	if reason != nil {
		p.FailureReason = *reason
	}
	return p, nil
}

// GetAccount returns a customer account by id.
func (s *Service) GetAccount(ctx context.Context, accountID string) (Account, error) {
	if !id.Valid(accountID) {
		return Account{}, ErrNotFound
	}
	var a Account
	err := s.pool.QueryRow(ctx,
		`SELECT id, owner, currency, balance, created_at FROM accounts WHERE id = $1 AND kind = 'customer'`, accountID,
	).Scan(&a.ID, &a.Owner, &a.Currency, &a.Balance, &a.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Account{}, ErrNotFound
	}
	return a, err
}

func requestHash(req CreatePaymentRequest) string {
	b, _ := json.Marshal(req) // fixed field order: deterministic for a normalized request
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
