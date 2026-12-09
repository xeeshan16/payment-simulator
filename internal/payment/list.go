package payment

import (
	"context"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/xeeshan16/payment-simulator/internal/id"
)

// Page sizes for ListAccountPayments.
const (
	DefaultPageSize = 50
	MaxPageSize     = 100
)

// ListAccountPaymentsRequest asks for one page of an account's payments,
// newest first. Cursor is empty for the first page and otherwise the
// NextCursor of the previous page. A zero Limit means DefaultPageSize.
type ListAccountPaymentsRequest struct {
	AccountID string
	Limit     int
	Cursor    string
}

// PaymentPage is one page of payments. NextCursor is empty on the last page.
type PaymentPage struct {
	Payments   []Payment `json:"payments"`
	NextCursor string    `json:"next_cursor,omitempty"`
}

// cursor is the position after the last payment of a page: payments are
// ordered by (created_at, id) descending, and the id breaks ties between
// payments created in the same microsecond.
type cursor struct {
	createdAt time.Time
	id        string
}

// encode is opaque to clients: base64url of "<unix micros>:<payment id>".
// Postgres stores microseconds, so the timestamp round-trips exactly.
func (c cursor) encode() string {
	return base64.RawURLEncoding.EncodeToString(
		[]byte(strconv.FormatInt(c.createdAt.UnixMicro(), 10) + ":" + c.id))
}

func decodeCursor(s string) (cursor, error) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return cursor{}, invalid("cursor is invalid")
	}
	micros, paymentID, ok := strings.Cut(string(b), ":")
	if !ok || !id.Valid(paymentID) {
		return cursor{}, invalid("cursor is invalid")
	}
	n, err := strconv.ParseInt(micros, 10, 64)
	if err != nil {
		return cursor{}, invalid("cursor is invalid")
	}
	return cursor{createdAt: time.UnixMicro(n).UTC(), id: paymentID}, nil
}

func (r *ListAccountPaymentsRequest) normalize() (cursor, bool, error) {
	r.AccountID = strings.ToLower(r.AccountID)
	switch {
	case r.Limit == 0:
		r.Limit = DefaultPageSize
	case r.Limit < 0 || r.Limit > MaxPageSize:
		return cursor{}, false, invalid("limit must be between 1 and %d", MaxPageSize)
	}
	if r.Cursor == "" {
		return cursor{}, false, nil
	}
	c, err := decodeCursor(r.Cursor)
	if err != nil {
		return cursor{}, false, err
	}
	return c, true, nil
}

// listPaymentsSQL reads one page of an account's payments, sent or received.
// Each side is its own keyset scan on (account, created_at, id), so a page
// costs at most two short index range scans however long the history is; an
// OR across the two columns could use neither index for ordering. A payment
// never has the same account on both sides, so UNION ALL has no duplicates.
// %s is replaced by the keyset condition on later pages and by TRUE on the
// first.
const listPaymentsSQL = `
SELECT id, from_account, to_account, amount, currency, reference, status, failure_reason, created_at
FROM (
	(SELECT * FROM payments WHERE from_account = $1 AND %[1]s ORDER BY created_at DESC, id DESC LIMIT $2)
	UNION ALL
	(SELECT * FROM payments WHERE to_account = $1 AND %[1]s ORDER BY created_at DESC, id DESC LIMIT $2)
) p
ORDER BY created_at DESC, id DESC
LIMIT $2`

const keysetCondition = `(created_at, id) < ($3::timestamptz, $4::uuid)`

// ListAccountPayments returns an account's payments, sent and received,
// newest first, using keyset pagination: a page is located by the last
// payment of the previous page, not by an offset, so pages stay cheap deep
// into a long history and do not shift when new payments arrive. Payments
// created after the first page was read appear on a new first page, not
// mid-listing.
//
// An unknown account returns ErrNotFound, even for a valid cursor.
func (s *Service) ListAccountPayments(ctx context.Context, req ListAccountPaymentsRequest) (PaymentPage, error) {
	after, hasCursor, err := req.normalize()
	if err != nil {
		return PaymentPage{}, err
	}
	if !id.Valid(req.AccountID) {
		return PaymentPage{}, ErrNotFound
	}

	var page PaymentPage
	err = pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var exists bool
		if err := tx.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM accounts WHERE id = $1 AND kind = 'customer')`, req.AccountID,
		).Scan(&exists); err != nil {
			return fmt.Errorf("look up account: %w", err)
		}
		if !exists {
			return ErrNotFound
		}

		// One extra row tells whether another page follows.
		args := []any{req.AccountID, req.Limit + 1}
		cond := "TRUE"
		if hasCursor {
			cond = keysetCondition
			args = append(args, after.createdAt, after.id)
		}
		rows, err := tx.Query(ctx, fmt.Sprintf(listPaymentsSQL, cond), args...)
		if err != nil {
			return fmt.Errorf("list payments: %w", err)
		}
		page.Payments, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (Payment, error) {
			var p Payment
			var status string
			var reason *string
			if err := row.Scan(&p.ID, &p.FromAccount, &p.ToAccount, &p.Amount, &p.Currency,
				&p.Reference, &status, &reason, &p.CreatedAt); err != nil {
				return Payment{}, err
			}
			p.Status = Status(status)
			if reason != nil {
				p.FailureReason = *reason
			}
			return p, nil
		})
		if err != nil {
			return fmt.Errorf("list payments: %w", err)
		}
		return nil
	})
	if err != nil {
		return PaymentPage{}, err
	}

	if page.Payments == nil {
		page.Payments = []Payment{} // an empty page is [] in JSON, not null
	}
	if len(page.Payments) > req.Limit {
		page.Payments = page.Payments[:req.Limit]
		last := page.Payments[req.Limit-1]
		page.NextCursor = cursor{createdAt: last.CreatedAt, id: last.ID}.encode()
	}
	return page, nil
}
