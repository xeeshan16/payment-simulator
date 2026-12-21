package payment

import (
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/xeeshan16/payment-simulator/internal/id"
)

// Fuzz targets for request validation and the idempotency hash. They need no
// database: normalize and the hash functions are pure. `go test` runs the
// seed corpus; explore further with, for example,
//
//	go test ./internal/payment -run '^$' -fuzz FuzzPaymentRequestHash -fuzztime 1m

const (
	fuzzAccountA = "0190a1b2-0000-7000-8000-000000000001"
	fuzzAccountB = "0190a1b2-0000-7000-8000-000000000002"
)

// checkValidationError fails unless err is nil or a *ValidationError: a
// malformed request must never surface as any other kind of error.
func checkValidationError(t *testing.T, err error) {
	t.Helper()
	var ve *ValidationError
	if err != nil && !errors.As(err, &ve) {
		t.Fatalf("normalize returned %T %v, want *ValidationError", err, err)
	}
}

// checkStorable fails if an accepted text field could not be stored in a
// Postgres TEXT column or would be altered by JSON encoding.
func checkStorable(t *testing.T, field, s string) {
	t.Helper()
	if !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
		t.Fatalf("accepted %s %q is not storable text", field, s)
	}
}

func checkHash(t *testing.T, h string) {
	t.Helper()
	if b, err := hex.DecodeString(h); err != nil || len(b) != 32 {
		t.Fatalf("hash %q is not a hex SHA-256 digest", h)
	}
}

func FuzzOpenAccountRequestNormalize(f *testing.F) {
	f.Add("alice", "AED", int64(1_000))
	f.Add("  bob  ", " usd ", int64(0))
	f.Add("", "AED", int64(0))
	f.Add("carol", "AE", int64(0))
	f.Add("dave", "AED", int64(-1))
	f.Add("e\x00ve", "AED", int64(0))
	f.Add("\xff", "AED", int64(0))
	f.Fuzz(func(t *testing.T, owner, currency string, balance int64) {
		req := OpenAccountRequest{Owner: owner, Currency: currency, OpeningBalance: balance}
		err := req.normalize()
		checkValidationError(t, err)
		if err != nil {
			return
		}
		if req.Owner == "" || req.Owner != strings.TrimSpace(req.Owner) {
			t.Fatalf("accepted owner %q", req.Owner)
		}
		checkStorable(t, "owner", req.Owner)
		if !validCurrency(req.Currency) {
			t.Fatalf("accepted currency %q", req.Currency)
		}
		if req.OpeningBalance < 0 {
			t.Fatalf("accepted opening balance %d", req.OpeningBalance)
		}
		again := req
		if err := again.normalize(); err != nil || again != req {
			t.Fatalf("normalize is not idempotent: %+v -> %+v, %v", req, again, err)
		}
	})
}

func FuzzCreatePaymentRequestNormalize(f *testing.F) {
	f.Add(fuzzAccountA, fuzzAccountB, int64(100), "AED", "invoice 42")
	f.Add(strings.ToUpper(fuzzAccountA), fuzzAccountB, int64(1), " aed ", "")
	f.Add(fuzzAccountA, fuzzAccountA, int64(1), "AED", "")
	f.Add(fuzzAccountA, "not-a-uuid", int64(1), "AED", "")
	f.Add(fuzzAccountA, fuzzAccountB, int64(0), "AED", "")
	f.Add(fuzzAccountA, fuzzAccountB, int64(-1), "AED", "")
	f.Add(fuzzAccountA, fuzzAccountB, int64(1), "A1D", "")
	f.Add(fuzzAccountA, fuzzAccountB, int64(1), "AED", strings.Repeat("x", maxReferenceLen+1))
	f.Add(fuzzAccountA, fuzzAccountB, int64(1), "AED", "a\x00b")
	f.Add(fuzzAccountA, fuzzAccountB, int64(1), "AED", "\xff")
	f.Fuzz(func(t *testing.T, from, to string, amount int64, currency, reference string) {
		req := CreatePaymentRequest{FromAccount: from, ToAccount: to, Amount: amount, Currency: currency, Reference: reference}
		err := req.normalize()
		checkValidationError(t, err)
		if err != nil {
			return
		}
		switch {
		case !id.Valid(req.FromAccount) || req.FromAccount != strings.ToLower(req.FromAccount):
			t.Fatalf("accepted from_account %q", req.FromAccount)
		case !id.Valid(req.ToAccount) || req.ToAccount != strings.ToLower(req.ToAccount):
			t.Fatalf("accepted to_account %q", req.ToAccount)
		case req.FromAccount == req.ToAccount:
			t.Fatalf("accepted a transfer from %s to itself", req.FromAccount)
		case req.Amount <= 0:
			t.Fatalf("accepted amount %d", req.Amount)
		case !validCurrency(req.Currency):
			t.Fatalf("accepted currency %q", req.Currency)
		case len(req.Reference) > maxReferenceLen:
			t.Fatalf("accepted a %d-byte reference", len(req.Reference))
		}
		checkStorable(t, "reference", req.Reference)

		// A retry sends the request again, and the service normalizes it
		// again: the result and its hash must not change.
		again := req
		if err := again.normalize(); err != nil || again != req {
			t.Fatalf("normalize is not idempotent: %+v -> %+v, %v", req, again, err)
		}
		h := requestHash(req)
		checkHash(t, h)
		if requestHash(again) != h {
			t.Fatal("requestHash is not deterministic")
		}

		// The same fields sent as an authorization must not share a hash
		// with the payment, so reusing a payment's key is a key reuse.
		auth := AuthorizePaymentRequest(req)
		if err := auth.normalize(); err != nil || CreatePaymentRequest(auth) != req {
			t.Fatalf("authorization normalizes differently: %+v, %v", auth, err)
		}
		ah := authorizeRequestHash(auth)
		checkHash(t, ah)
		if ah == h {
			t.Fatal("authorization and payment requests hash alike")
		}
	})
}

func FuzzRefundPaymentRequestNormalize(f *testing.F) {
	f.Add(fuzzAccountA, int64(10), "duplicate charge")
	f.Add(strings.ToUpper(fuzzAccountA), int64(1), "")
	f.Add("abc", int64(1), "")
	f.Add(fuzzAccountA, int64(0), "")
	f.Add(fuzzAccountA, int64(1), strings.Repeat("x", maxReferenceLen+1))
	f.Add(fuzzAccountA, int64(1), "dup\x00")
	f.Add(fuzzAccountA, int64(1), "\xc3")
	f.Fuzz(func(t *testing.T, paymentID string, amount int64, reason string) {
		req := RefundPaymentRequest{PaymentID: paymentID, Amount: amount, Reason: reason}
		err := req.normalize()
		checkValidationError(t, err)
		if err != nil {
			return
		}
		switch {
		case !id.Valid(req.PaymentID) || req.PaymentID != strings.ToLower(req.PaymentID):
			t.Fatalf("accepted payment_id %q", req.PaymentID)
		case req.Amount <= 0:
			t.Fatalf("accepted amount %d", req.Amount)
		case len(req.Reason) > maxReferenceLen:
			t.Fatalf("accepted a %d-byte reason", len(req.Reason))
		}
		checkStorable(t, "reason", req.Reason)

		again := req
		if err := again.normalize(); err != nil || again != req {
			t.Fatalf("normalize is not idempotent: %+v -> %+v, %v", req, again, err)
		}
		h := refundRequestHash(req)
		checkHash(t, h)
		if refundRequestHash(again) != h {
			t.Fatal("refundRequestHash is not deterministic")
		}
	})
}

// FuzzPaymentRequestHash checks that the idempotency hash tells requests
// apart exactly as normalization does: two accepted requests hash alike if
// and only if they normalize to the same request. A collision would replay
// one payment's response for a different payment; a spurious difference
// would reject an honest retry as a key reuse.
func FuzzPaymentRequestHash(f *testing.F) {
	f.Add(fuzzAccountA, fuzzAccountB, int64(100), "AED", "invoice 42", fuzzAccountA, fuzzAccountB, int64(100), "AED", "invoice 42")
	f.Add(fuzzAccountA, fuzzAccountB, int64(100), "aed", "", strings.ToUpper(fuzzAccountA), fuzzAccountB, int64(100), " AED", "")
	f.Add(fuzzAccountA, fuzzAccountB, int64(100), "AED", "", fuzzAccountB, fuzzAccountA, int64(100), "AED", "")
	f.Add(fuzzAccountA, fuzzAccountB, int64(100), "AED", "", fuzzAccountA, fuzzAccountB, int64(101), "AED", "")
	f.Add(fuzzAccountA, fuzzAccountB, int64(100), "AED", "", fuzzAccountA, fuzzAccountB, int64(100), "USD", "")
	f.Add(fuzzAccountA, fuzzAccountB, int64(100), "AED", "a", fuzzAccountA, fuzzAccountB, int64(100), "AED", "a ")
	f.Add(fuzzAccountA, fuzzAccountB, int64(100), "AED", "\xff", fuzzAccountA, fuzzAccountB, int64(100), "AED", "\xfe")
	f.Add(fuzzAccountA, fuzzAccountB, int64(100), "AED", "\ufffd", fuzzAccountA, fuzzAccountB, int64(100), "AED", "\xff")
	f.Fuzz(func(t *testing.T, from1, to1 string, amount1 int64, currency1, reference1, from2, to2 string, amount2 int64, currency2, reference2 string) {
		a := CreatePaymentRequest{FromAccount: from1, ToAccount: to1, Amount: amount1, Currency: currency1, Reference: reference1}
		b := CreatePaymentRequest{FromAccount: from2, ToAccount: to2, Amount: amount2, Currency: currency2, Reference: reference2}
		if a.normalize() != nil || b.normalize() != nil {
			return
		}
		if same, sameHash := a == b, requestHash(a) == requestHash(b); same != sameHash {
			t.Fatalf("requests equal: %v, hashes equal: %v\na: %+v\nb: %+v", same, sameHash, a, b)
		}
	})
}
