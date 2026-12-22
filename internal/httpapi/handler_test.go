package httpapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xeeshan16/payment-simulator/internal/httpapi"
	"github.com/xeeshan16/payment-simulator/internal/metrics"
	"github.com/xeeshan16/payment-simulator/internal/payment"
	"github.com/xeeshan16/payment-simulator/internal/testutil"
	"github.com/xeeshan16/payment-simulator/internal/tracectx"
)

// The tests in this file exercise the HTTP layer alone, against a fake
// service: they need no database, so they run with plain `go test`. The
// integration tests in httpapi_test.go cover the same routes end to end.

const (
	accountA        = "0190a1b2-0000-7000-8000-00000000000a"
	accountB        = "0190a1b2-0000-7000-8000-00000000000b"
	paymentID       = "0190a1b2-0000-7000-8000-0000000000c1"
	refundID        = "0190a1b2-0000-7000-8000-0000000000d1"
	authorizationID = "0190a1b2-0000-7000-8000-0000000000e1"
)

var (
	createdAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	expiresAt = createdAt.Add(7 * 24 * time.Hour)
	closedAt  = createdAt.Add(time.Hour)
)

// call is one service call as the fake saw it.
type call struct {
	method      string
	key         string
	id          string
	req         any
	traceparent string
}

// fakeService records every call and answers with fixed, valid objects, or
// with err when it is set. replayed is returned by the calls that report it.
type fakeService struct {
	mu       sync.Mutex
	calls    []call
	replayed bool
	err      error
}

func (f *fakeService) record(ctx context.Context, c call) error {
	c.traceparent = tracectx.FromContext(ctx).String()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, c)
	return f.err
}

func (f *fakeService) recorded() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]call(nil), f.calls...)
}

func testPayment() payment.Payment {
	return payment.Payment{ID: paymentID, FromAccount: accountA, ToAccount: accountB, Amount: 250,
		Currency: "AED", Reference: "invoice 7", Status: payment.StatusCompleted, CreatedAt: createdAt}
}

func testAuthorization(status payment.AuthorizationStatus) payment.Authorization {
	a := payment.Authorization{ID: authorizationID, FromAccount: accountA, ToAccount: accountB, Amount: 250,
		Currency: "AED", Reference: "invoice 7", Status: status, ExpiresAt: &expiresAt, CreatedAt: createdAt}
	if status != payment.AuthorizationAuthorized {
		a.ClosedAt = &closedAt
	}
	if status == payment.AuthorizationCaptured {
		a.PaymentID = paymentID
	}
	return a
}

func (f *fakeService) OpenAccount(ctx context.Context, req payment.OpenAccountRequest) (payment.Account, error) {
	if err := f.record(ctx, call{method: "OpenAccount", req: req}); err != nil {
		return payment.Account{}, err
	}
	return payment.Account{ID: accountA, Owner: req.Owner, Currency: "AED", Balance: req.OpeningBalance, CreatedAt: createdAt}, nil
}

func (f *fakeService) GetAccount(ctx context.Context, id string) (payment.Account, error) {
	if err := f.record(ctx, call{method: "GetAccount", id: id}); err != nil {
		return payment.Account{}, err
	}
	return payment.Account{ID: accountA, Owner: "alice", Currency: "AED", Balance: 100, CreatedAt: createdAt}, nil
}

func (f *fakeService) ListAccountPayments(ctx context.Context, req payment.ListAccountPaymentsRequest) (payment.PaymentPage, error) {
	if err := f.record(ctx, call{method: "ListAccountPayments", req: req}); err != nil {
		return payment.PaymentPage{}, err
	}
	return payment.PaymentPage{Payments: []payment.Payment{testPayment()}, NextCursor: "next"}, nil
}

func (f *fakeService) CreatePayment(ctx context.Context, key string, req payment.CreatePaymentRequest) (payment.Payment, bool, error) {
	if err := f.record(ctx, call{method: "CreatePayment", key: key, req: req}); err != nil {
		return payment.Payment{}, false, err
	}
	return testPayment(), f.replayed, nil
}

func (f *fakeService) GetPayment(ctx context.Context, id string) (payment.Payment, error) {
	if err := f.record(ctx, call{method: "GetPayment", id: id}); err != nil {
		return payment.Payment{}, err
	}
	return testPayment(), nil
}

func (f *fakeService) RefundPayment(ctx context.Context, key string, req payment.RefundPaymentRequest) (payment.Refund, bool, error) {
	if err := f.record(ctx, call{method: "RefundPayment", key: key, req: req}); err != nil {
		return payment.Refund{}, false, err
	}
	return payment.Refund{ID: refundID, PaymentID: paymentID, Amount: 100, Currency: "AED",
		Reason: "damaged", Status: payment.StatusCompleted, CreatedAt: createdAt}, f.replayed, nil
}

func (f *fakeService) GetRefund(ctx context.Context, id string) (payment.Refund, error) {
	if err := f.record(ctx, call{method: "GetRefund", id: id}); err != nil {
		return payment.Refund{}, err
	}
	return payment.Refund{ID: refundID, PaymentID: paymentID, Amount: 100, Currency: "AED",
		Reason: "damaged", Status: payment.StatusCompleted, CreatedAt: createdAt}, nil
}

func (f *fakeService) AuthorizePayment(ctx context.Context, key string, req payment.AuthorizePaymentRequest) (payment.Authorization, bool, error) {
	if err := f.record(ctx, call{method: "AuthorizePayment", key: key, req: req}); err != nil {
		return payment.Authorization{}, false, err
	}
	return testAuthorization(payment.AuthorizationAuthorized), f.replayed, nil
}

func (f *fakeService) GetAuthorization(ctx context.Context, id string) (payment.Authorization, error) {
	if err := f.record(ctx, call{method: "GetAuthorization", id: id}); err != nil {
		return payment.Authorization{}, err
	}
	return testAuthorization(payment.AuthorizationAuthorized), nil
}

func (f *fakeService) CaptureAuthorization(ctx context.Context, id string) (payment.Authorization, bool, error) {
	if err := f.record(ctx, call{method: "CaptureAuthorization", id: id}); err != nil {
		return payment.Authorization{}, false, err
	}
	return testAuthorization(payment.AuthorizationCaptured), f.replayed, nil
}

func (f *fakeService) VoidAuthorization(ctx context.Context, id string) (payment.Authorization, bool, error) {
	if err := f.record(ctx, call{method: "VoidAuthorization", id: id}); err != nil {
		return payment.Authorization{}, false, err
	}
	return testAuthorization(payment.AuthorizationVoided), f.replayed, nil
}

// send serves one request with the API backed by svc, checks the exchange
// against the OpenAPI document and returns the response and its body.
func send(t *testing.T, svc httpapi.Service, method, target string, header http.Header, body string) (*http.Response, []byte) {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	for name, values := range header {
		for _, v := range values {
			req.Header.Add(name, v)
		}
	}
	rec := httptest.NewRecorder()
	httpapi.New(svc, testutil.Logger(t), metrics.NewRegistry()).ServeHTTP(rec, req)
	resp := rec.Result()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if err := loadSpec(t).checkExchange(req, []byte(body), resp, got); err != nil {
		t.Errorf("%s %s: does not match openapi.json: %v", method, target, err)
	}
	return resp, got
}

func withKey(key string) http.Header {
	h := http.Header{}
	if key != "" {
		h.Set(httpapi.HeaderIdempotencyKey, key)
	}
	return h
}

const (
	paymentBody = `{"from_account":"` + accountA + `","to_account":"` + accountB + `","amount":250,"currency":"aed","reference":"invoice 7"}`
	refundBody  = `{"amount":100,"reason":"damaged"}`
)

// The handlers hand the service the path id, the idempotency key and the body
// as sent: normalizing and validating them is the service's job.
func TestHandlersPassRequestsToTheService(t *testing.T) {
	t.Parallel()
	paymentReq := payment.CreatePaymentRequest{FromAccount: accountA, ToAccount: accountB, Amount: 250, Currency: "aed", Reference: "invoice 7"}
	cases := []struct {
		name   string
		method string
		target string
		key    string
		body   string
		status int
		want   call
	}{
		{"open account", "POST", "/v1/accounts", "", `{"owner":"alice","currency":"AED","opening_balance":100}`, 201,
			call{method: "OpenAccount", req: payment.OpenAccountRequest{Owner: "alice", Currency: "AED", OpeningBalance: 100}}},
		{"get account", "GET", "/v1/accounts/" + accountA, "", "", 200,
			call{method: "GetAccount", id: accountA}},
		{"first page of payments", "GET", "/v1/accounts/" + accountA + "/payments", "", "", 200,
			call{method: "ListAccountPayments", req: payment.ListAccountPaymentsRequest{AccountID: accountA}}},
		{"later page of payments", "GET", "/v1/accounts/" + accountA + "/payments?limit=5&cursor=abc", "", "", 200,
			call{method: "ListAccountPayments", req: payment.ListAccountPaymentsRequest{AccountID: accountA, Limit: 5, Cursor: "abc"}}},
		{"create payment", "POST", "/v1/payments", "key-1", paymentBody, 201,
			call{method: "CreatePayment", key: "key-1", req: paymentReq}},
		{"get payment", "GET", "/v1/payments/" + paymentID, "", "", 200,
			call{method: "GetPayment", id: paymentID}},
		{"refund payment", "POST", "/v1/payments/" + paymentID + "/refunds", "key-2", refundBody, 201,
			call{method: "RefundPayment", key: "key-2", req: payment.RefundPaymentRequest{PaymentID: paymentID, Amount: 100, Reason: "damaged"}}},
		{"get refund", "GET", "/v1/refunds/" + refundID, "", "", 200,
			call{method: "GetRefund", id: refundID}},
		{"authorize payment", "POST", "/v1/authorizations", "key-3", paymentBody, 201,
			call{method: "AuthorizePayment", key: "key-3", req: payment.AuthorizePaymentRequest(paymentReq)}},
		{"get authorization", "GET", "/v1/authorizations/" + authorizationID, "", "", 200,
			call{method: "GetAuthorization", id: authorizationID}},
		{"capture authorization", "POST", "/v1/authorizations/" + authorizationID + "/capture", "", "", 200,
			call{method: "CaptureAuthorization", id: authorizationID}},
		{"void authorization", "POST", "/v1/authorizations/" + authorizationID + "/void", "", "", 200,
			call{method: "VoidAuthorization", id: authorizationID}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := &fakeService{}
			resp, body := send(t, svc, tc.method, tc.target, withKey(tc.key), tc.body)
			if resp.StatusCode != tc.status {
				t.Errorf("status %d, want %d: %s", resp.StatusCode, tc.status, body)
			}
			if v := resp.Header.Get(httpapi.HeaderReplayed); v != "" {
				t.Errorf("%s = %q on a first call", httpapi.HeaderReplayed, v)
			}
			if got := svc.recorded(); len(got) != 1 || !reflect.DeepEqual(got[0], tc.want) {
				t.Errorf("service calls %+v, want [%+v]", got, tc.want)
			}
		})
	}
}

// A replayed create answers 200 instead of 201, and every replay carries the
// replayed header.
func TestReplaysAnswerOKWithTheReplayedHeader(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		target string
		key    string
		body   string
		first  int
	}{
		{"payment", "/v1/payments", "k", paymentBody, 201},
		{"refund", "/v1/payments/" + paymentID + "/refunds", "k", refundBody, 201},
		{"authorization", "/v1/authorizations", "k", paymentBody, 201},
		{"capture", "/v1/authorizations/" + authorizationID + "/capture", "", "", 200},
		{"void", "/v1/authorizations/" + authorizationID + "/void", "", "", 200},
	}
	for _, tc := range cases {
		for _, replayed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s replayed=%t", tc.name, replayed), func(t *testing.T) {
				wantStatus, wantHeader := tc.first, ""
				if replayed {
					wantStatus, wantHeader = http.StatusOK, "true"
				}
				resp, body := send(t, &fakeService{replayed: replayed}, "POST", tc.target, withKey(tc.key), tc.body)
				if resp.StatusCode != wantStatus {
					t.Errorf("status %d, want %d: %s", resp.StatusCode, wantStatus, body)
				}
				if got := resp.Header.Get(httpapi.HeaderReplayed); got != wantHeader {
					t.Errorf("%s = %q, want %q", httpapi.HeaderReplayed, got, wantHeader)
				}
			})
		}
	}
}

// Every service error maps to its status and code, also when it is wrapped,
// and an unexpected error does not leak its message to the client.
func TestServiceErrorsMapToStatusAndCode(t *testing.T) {
	t.Parallel()
	cases := []struct {
		err    error
		status int
		code   string
	}{
		{&payment.ValidationError{Msg: "amount must be a positive number of minor units"}, 400, "invalid_request"},
		{payment.ErrNotFound, 404, "not_found"},
		{payment.ErrIdempotencyKeyInProgress, 409, "idempotency_key_in_progress"},
		{payment.ErrCurrencyMismatch, 422, "currency_mismatch"},
		{payment.ErrIdempotencyKeyReused, 422, "idempotency_key_reused"},
		{payment.ErrPaymentNotRefundable, 422, "payment_not_refundable"},
		{payment.ErrRefundExceedsPayment, 422, "refund_exceeds_payment"},
		{payment.ErrAuthorizationNotOpen, 422, "authorization_not_open"},
		{payment.ErrAuthorizationExpired, 422, "authorization_expired"},
		{errors.New("connection refused by db.internal:5432"), 500, "internal"},
	}
	for _, tc := range cases {
		for _, wrapped := range []bool{false, true} {
			err := tc.err
			if wrapped {
				err = fmt.Errorf("create payment: %w", err)
			}
			t.Run(fmt.Sprintf("%s wrapped=%t", tc.code, wrapped), func(t *testing.T) {
				resp, body := send(t, &fakeService{err: err}, "POST", "/v1/payments", withKey("k"), paymentBody)
				var e struct{ Code, Message string }
				if err := json.Unmarshal(body, &e); err != nil {
					t.Fatalf("decode %s: %v", body, err)
				}
				if resp.StatusCode != tc.status || e.Code != tc.code {
					t.Errorf("got %d %q, want %d %q", resp.StatusCode, e.Code, tc.status, tc.code)
				}
				switch tc.code {
				case "invalid_request":
					if want := "amount must be a positive number of minor units"; e.Message != want {
						t.Errorf("message %q, want %q", e.Message, want)
					}
				case "internal":
					if e.Message != "internal error" || strings.Contains(string(body), "db.internal") {
						t.Errorf("internal error leaked to the client: %s", body)
					}
				}
			})
		}
	}
}

// Bodies the API cannot decode, and limits it cannot parse, are rejected
// before the service is called.
func TestMalformedRequestsDoNotReachTheService(t *testing.T) {
	t.Parallel()
	listPayments := "/v1/accounts/" + accountA + "/payments"
	cases := []struct {
		name   string
		method string
		target string
		body   string
		code   string
	}{
		{"malformed json", "POST", "/v1/payments", `{"amount":`, "invalid_json"},
		{"empty body", "POST", "/v1/authorizations", "", "invalid_json"},
		{"unknown field", "POST", "/v1/payments", `{"amount":1,"surprise":true}`, "invalid_json"},
		{"wrong type", "POST", "/v1/accounts", `{"owner":7,"currency":"AED"}`, "invalid_json"},
		{"payment id in a refund body", "POST", "/v1/payments/" + paymentID + "/refunds",
			`{"payment_id":"` + paymentID + `","amount":1}`, "invalid_json"},
		{"body over 64 KiB", "POST", "/v1/payments",
			`{"reference":"` + strings.Repeat("x", 1<<16) + `"}`, "invalid_json"},
		{"non-numeric limit", "GET", listPayments + "?limit=ten", "", "invalid_request"},
		{"zero limit", "GET", listPayments + "?limit=0", "", "invalid_request"},
		{"negative limit", "GET", listPayments + "?limit=-1", "", "invalid_request"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := &fakeService{}
			resp, body := send(t, svc, tc.method, tc.target, withKey("k"), tc.body)
			var e struct{ Code string }
			if err := json.Unmarshal(body, &e); err != nil {
				t.Fatalf("decode %s: %v", body, err)
			}
			if resp.StatusCode != http.StatusBadRequest || e.Code != tc.code {
				t.Errorf("got %d %q, want 400 %q", resp.StatusCode, e.Code, tc.code)
			}
			if got := svc.recorded(); len(got) != 0 {
				t.Errorf("service was called: %+v", got)
			}
		})
	}
}

// A single valid traceparent header reaches the service in the request
// context; a malformed or repeated one is dropped.
func TestTraceparentReachesTheServiceContext(t *testing.T) {
	t.Parallel()
	const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	for _, tc := range []struct {
		name    string
		headers []string
		want    string
	}{
		{"valid", []string{traceparent}, traceparent},
		{"missing", nil, ""},
		{"malformed", []string{"not-a-trace"}, ""},
		{"repeated", []string{traceparent, traceparent}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &fakeService{}
			header := withKey("k")
			for _, v := range tc.headers {
				header.Add(tracectx.Header, v)
			}
			if resp, body := send(t, svc, "POST", "/v1/payments", header, paymentBody); resp.StatusCode != http.StatusCreated {
				t.Fatalf("status %d: %s", resp.StatusCode, body)
			}
			got := svc.recorded()
			if len(got) != 1 {
				t.Fatalf("service calls %+v, want one", got)
			}
			if got[0].traceparent != tc.want {
				t.Errorf("traceparent in context = %q, want %q", got[0].traceparent, tc.want)
			}
		})
	}
}
