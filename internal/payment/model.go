// Package payment owns accounts, transfers between them, the double-entry
// ledger, idempotency keys and the outbox events that describe each outcome.
package payment

import (
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/xeeshan16/payment-simulator/internal/id"
)

// Status of a payment. A payment is decided synchronously, so it is only ever
// stored as completed or rejected.
type Status string

const (
	StatusCompleted Status = "completed"
	StatusRejected  Status = "rejected"
)

// Reasons a payment can be rejected after it has been accepted for processing.
const (
	ReasonInsufficientFunds = "insufficient_funds"
)

// Event types written to the outbox.
const (
	EventPaymentCompleted = "payment.completed"
	EventPaymentRejected  = "payment.rejected"
	EventRefundCompleted  = "refund.completed"
	EventRefundRejected   = "refund.rejected"

	EventAuthorizationApproved = "authorization.approved"
	EventAuthorizationRejected = "authorization.rejected"
	EventAuthorizationVoided   = "authorization.voided"
	EventAuthorizationExpired  = "authorization.expired"
)

// AuthorizationStatus is the state of a two-phase payment. An authorization
// is decided synchronously, like a payment: it either holds the funds or is
// rejected. An open hold (authorized) is later closed exactly once, by a
// capture to the payee, a void back to the payer, or, once it is past its
// expiry, by the HoldExpirer releasing it back to the payer.
type AuthorizationStatus string

const (
	AuthorizationAuthorized AuthorizationStatus = "authorized"
	AuthorizationRejected   AuthorizationStatus = "rejected"
	AuthorizationCaptured   AuthorizationStatus = "captured"
	AuthorizationVoided     AuthorizationStatus = "voided"
	AuthorizationExpired    AuthorizationStatus = "expired"
)

// Account is a customer account (or the per-currency funding account).
type Account struct {
	ID        string    `json:"id"`
	Owner     string    `json:"owner"`
	Currency  string    `json:"currency"`
	Balance   int64     `json:"balance"`
	CreatedAt time.Time `json:"created_at"`
}

// Payment is a transfer of Amount minor units between two accounts.
type Payment struct {
	ID            string    `json:"id"`
	FromAccount   string    `json:"from_account"`
	ToAccount     string    `json:"to_account"`
	Amount        int64     `json:"amount"`
	Currency      string    `json:"currency"`
	Reference     string    `json:"reference"`
	Status        Status    `json:"status"`
	FailureReason string    `json:"failure_reason,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
}

// Refund returns Amount minor units of a completed payment from its
// recipient to its payer. Status and FailureReason follow the same rules as
// a payment's: a refund the recipient cannot cover is recorded as rejected.
type Refund struct {
	ID            string    `json:"id"`
	PaymentID     string    `json:"payment_id"`
	Amount        int64     `json:"amount"`
	Currency      string    `json:"currency"`
	Reason        string    `json:"reason"`
	Status        Status    `json:"status"`
	FailureReason string    `json:"failure_reason,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
}

// Authorization holds Amount minor units of the payer's funds for a later
// capture to the payee (ADR 8). ExpiresAt is set on every hold; a rejected
// authorization holds nothing and has none. A captured authorization names
// the payment its capture created, and ClosedAt records when a hold was
// captured, voided or expired.
type Authorization struct {
	ID            string              `json:"id"`
	FromAccount   string              `json:"from_account"`
	ToAccount     string              `json:"to_account"`
	Amount        int64               `json:"amount"`
	Currency      string              `json:"currency"`
	Reference     string              `json:"reference"`
	Status        AuthorizationStatus `json:"status"`
	FailureReason string              `json:"failure_reason,omitempty"`
	ExpiresAt     *time.Time          `json:"expires_at,omitempty"`
	PaymentID     string              `json:"payment_id,omitempty"`
	ClosedAt      *time.Time          `json:"closed_at,omitempty"`
	CreatedAt     time.Time           `json:"created_at"`
}

// Event is the payload published for every payment, refund and
// authorization outcome. Refund events carry the original payment alongside
// the refund. Authorization events carry only the authorization: no payment
// exists for them, so the payment field is left out. A capture creates a
// payment and is published as its payment.completed event, which also
// carries the captured authorization.
type Event struct {
	EventID       string         `json:"event_id"`
	Type          string         `json:"type"`
	OccurredAt    time.Time      `json:"occurred_at"`
	Payment       Payment        `json:"payment,omitzero"`
	Refund        *Refund        `json:"refund,omitempty"`
	Authorization *Authorization `json:"authorization,omitempty"`
}

// OpenAccountRequest opens a customer account with an optional opening
// balance, funded from the system funding account for that currency.
type OpenAccountRequest struct {
	Owner          string `json:"owner"`
	Currency       string `json:"currency"`
	OpeningBalance int64  `json:"opening_balance"`
}

// CreatePaymentRequest moves money from one account to another.
type CreatePaymentRequest struct {
	FromAccount string `json:"from_account"`
	ToAccount   string `json:"to_account"`
	Amount      int64  `json:"amount"`
	Currency    string `json:"currency"`
	Reference   string `json:"reference"`
}

// AuthorizePaymentRequest holds funds for a later capture. It has the same
// fields and validation as a payment request.
type AuthorizePaymentRequest CreatePaymentRequest

// RefundPaymentRequest refunds part or all of a completed payment. Amount is
// in the payment's currency.
type RefundPaymentRequest struct {
	PaymentID string `json:"payment_id"`
	Amount    int64  `json:"amount"`
	Reason    string `json:"reason"`
}

// Errors returned by the service. Handlers map them to HTTP status codes.
var (
	ErrNotFound             = errors.New("not found")
	ErrCurrencyMismatch     = errors.New("currency does not match account currency")
	ErrIdempotencyKeyReused = errors.New("idempotency key was already used with a different request")
	// ErrIdempotencyKeyInProgress means another request holding the same key
	// did not finish within the key wait timeout. Nothing was written.
	ErrIdempotencyKeyInProgress = errors.New("a request with this idempotency key is still in progress")
	// ErrPaymentNotRefundable means the payment was rejected, so no money
	// moved and there is nothing to refund.
	ErrPaymentNotRefundable = errors.New("only completed payments can be refunded")
	// ErrRefundExceedsPayment means the refund is larger than what is left
	// of the payment after its completed refunds.
	ErrRefundExceedsPayment = errors.New("refund exceeds the amount left to refund")
	// ErrAuthorizationNotOpen means the authorization holds no funds: it was
	// rejected, or its hold was already closed another way (a captured
	// hold cannot be voided, a voided one cannot be captured, and an
	// expired one can be neither).
	ErrAuthorizationNotOpen = errors.New("authorization does not hold funds")
	// ErrAuthorizationExpired means the hold is past its expiry, so it can no
	// longer be captured. It can still be voided until the HoldExpirer
	// releases it.
	ErrAuthorizationExpired = errors.New("authorization has expired")
)

// ValidationError is returned for requests that are malformed before any
// state is read.
type ValidationError struct{ Msg string }

func (e *ValidationError) Error() string { return e.Msg }

func invalid(format string, args ...any) error {
	return &ValidationError{Msg: fmt.Sprintf(format, args...)}
}

const maxReferenceLen = 140

func (r *OpenAccountRequest) normalize() error {
	r.Owner = strings.TrimSpace(r.Owner)
	r.Currency = strings.ToUpper(strings.TrimSpace(r.Currency))
	switch {
	case r.Owner == "":
		return invalid("owner is required")
	case !storableText(r.Owner):
		return invalid("owner must be UTF-8 text without NUL characters")
	case !validCurrency(r.Currency):
		return invalid("currency must be a three-letter ISO 4217 code")
	case r.OpeningBalance < 0:
		return invalid("opening_balance cannot be negative")
	}
	return nil
}

func (r *CreatePaymentRequest) normalize() error {
	r.Currency = strings.ToUpper(strings.TrimSpace(r.Currency))
	r.FromAccount = strings.ToLower(r.FromAccount)
	r.ToAccount = strings.ToLower(r.ToAccount)
	switch {
	case !id.Valid(r.FromAccount):
		return invalid("from_account must be a UUID")
	case !id.Valid(r.ToAccount):
		return invalid("to_account must be a UUID")
	case r.FromAccount == r.ToAccount:
		return invalid("from_account and to_account must differ")
	case r.Amount <= 0:
		return invalid("amount must be a positive number of minor units")
	case !validCurrency(r.Currency):
		return invalid("currency must be a three-letter ISO 4217 code")
	case len(r.Reference) > maxReferenceLen:
		return invalid("reference must be at most %d characters", maxReferenceLen)
	case !storableText(r.Reference):
		return invalid("reference must be UTF-8 text without NUL characters")
	}
	return nil
}

func (r *AuthorizePaymentRequest) normalize() error {
	return (*CreatePaymentRequest)(r).normalize()
}

func (r *RefundPaymentRequest) normalize() error {
	r.PaymentID = strings.ToLower(r.PaymentID)
	switch {
	case !id.Valid(r.PaymentID):
		return invalid("payment_id must be a UUID")
	case r.Amount <= 0:
		return invalid("amount must be a positive number of minor units")
	case len(r.Reason) > maxReferenceLen:
		return invalid("reason must be at most %d characters", maxReferenceLen)
	case !storableText(r.Reason):
		return invalid("reason must be UTF-8 text without NUL characters")
	}
	return nil
}

// storableText reports whether s can be stored in a Postgres TEXT column and
// hashed without loss. Postgres rejects NUL characters and invalid UTF-8, so
// without this check such a request fails as an internal error after the
// transaction has started. encoding/json also replaces invalid UTF-8 with
// U+FFFD when computing the idempotency hash, so two different byte strings
// would otherwise hash alike.
func storableText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func validCurrency(c string) bool {
	if len(c) != 3 {
		return false
	}
	for i := 0; i < 3; i++ {
		if c[i] < 'A' || c[i] > 'Z' {
			return false
		}
	}
	return true
}
