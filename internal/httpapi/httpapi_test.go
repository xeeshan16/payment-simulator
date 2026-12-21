package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/xeeshan16/payment-simulator/internal/httpapi"
	"github.com/xeeshan16/payment-simulator/internal/metrics"
	"github.com/xeeshan16/payment-simulator/internal/payment"
	"github.com/xeeshan16/payment-simulator/internal/testutil"
)

type client struct {
	t   *testing.T
	srv *httptest.Server
}

func newClient(t *testing.T) *client {
	t.Helper()
	pool := testutil.NewDB(t)
	srv := httptest.NewServer(httpapi.New(payment.NewService(pool, "payments.events"), testutil.Logger(t), metrics.NewRegistry()))
	t.Cleanup(srv.Close)
	return &client{t: t, srv: srv}
}

// do sends a request and decodes the response into out. Every exchange is
// also checked against the OpenAPI document.
func (c *client) do(method, path, key string, body any, out any) *http.Response {
	c.t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if s, ok := body.(string); ok {
			buf.WriteString(s)
		} else if err := json.NewEncoder(&buf).Encode(body); err != nil {
			c.t.Fatal(err)
		}
	}
	sent := bytes.Clone(buf.Bytes())
	req, err := http.NewRequest(method, c.srv.URL+path, &buf)
	if err != nil {
		c.t.Fatal(err)
	}
	if key != "" {
		req.Header.Set(httpapi.HeaderIdempotencyKey, key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	received, err := io.ReadAll(resp.Body)
	if err != nil {
		c.t.Fatal(err)
	}
	if err := loadSpec(c.t).checkExchange(req, sent, resp, received); err != nil {
		c.t.Errorf("%s %s: does not match openapi.json: %v", method, path, err)
	}
	if out != nil {
		if err := json.Unmarshal(received, out); err != nil {
			c.t.Fatalf("%s %s: decode response: %v", method, path, err)
		}
	}
	return resp
}

func (c *client) account(owner string, balance int64) payment.Account {
	c.t.Helper()
	var acc payment.Account
	resp := c.do("POST", "/v1/accounts", "", map[string]any{"owner": owner, "currency": "AED", "opening_balance": balance}, &acc)
	if resp.StatusCode != http.StatusCreated {
		c.t.Fatalf("open account: status %d", resp.StatusCode)
	}
	return acc
}

func TestPaymentLifecycleOverHTTP(t *testing.T) {
	t.Parallel()
	c := newClient(t)
	alice, bob := c.account("alice", 5_000), c.account("bob", 0)
	body := map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 1_500, "currency": "AED", "reference": "invoice 42"}

	var created payment.Payment
	resp := c.do("POST", "/v1/payments", "order-42", body, &created)
	if resp.StatusCode != http.StatusCreated || resp.Header.Get(httpapi.HeaderReplayed) != "" {
		t.Fatalf("first request: status %d, replayed header %q", resp.StatusCode, resp.Header.Get(httpapi.HeaderReplayed))
	}

	var replay payment.Payment
	resp = c.do("POST", "/v1/payments", "order-42", body, &replay)
	if resp.StatusCode != http.StatusOK || resp.Header.Get(httpapi.HeaderReplayed) != "true" {
		t.Fatalf("retry: status %d, replayed header %q", resp.StatusCode, resp.Header.Get(httpapi.HeaderReplayed))
	}
	if replay.ID != created.ID {
		t.Fatalf("retry returned payment %s, want %s", replay.ID, created.ID)
	}

	var fetched payment.Payment
	if resp := c.do("GET", "/v1/payments/"+created.ID, "", nil, &fetched); resp.StatusCode != http.StatusOK || fetched.ID != created.ID {
		t.Fatalf("get payment: status %d, body %+v", resp.StatusCode, fetched)
	}
	var acc payment.Account
	if c.do("GET", "/v1/accounts/"+alice.ID, "", nil, &acc); acc.Balance != 3_500 {
		t.Errorf("alice balance = %d, want 3500", acc.Balance)
	}
}

func TestErrorResponses(t *testing.T) {
	t.Parallel()
	c := newClient(t)
	alice, bob := c.account("alice", 100), c.account("bob", 0)
	ok := map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 10, "currency": "AED"}
	c.do("POST", "/v1/payments", "used", ok, nil)

	cases := []struct {
		name   string
		method string
		path   string
		key    string
		body   any
		status int
		code   string
	}{
		{"missing idempotency key", "POST", "/v1/payments", "", ok, 400, "invalid_request"},
		{"malformed json", "POST", "/v1/payments", "k1", `{"amount":`, 400, "invalid_json"},
		{"unknown field", "POST", "/v1/payments", "k2", map[string]any{"amount": 1, "surprise": true}, 400, "invalid_json"},
		{"key reused with different body", "POST", "/v1/payments", "used",
			map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 99, "currency": "AED"}, 422, "idempotency_key_reused"},
		{"currency mismatch", "POST", "/v1/payments", "k3",
			map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 1, "currency": "USD"}, 422, "currency_mismatch"},
		{"nul in reference", "POST", "/v1/payments", "k4",
			map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 1, "currency": "AED", "reference": "invoice\x00 1"}, 400, "invalid_request"},
		{"nul in owner", "POST", "/v1/accounts", "", map[string]any{"owner": "al\x00ice", "currency": "AED"}, 400, "invalid_request"},
		{"unknown payment", "GET", "/v1/payments/00000000-0000-7000-8000-000000000000", "", nil, 404, "not_found"},
		{"non-uuid account", "GET", "/v1/accounts/abc", "", nil, 404, "not_found"},
		{"payments of an unknown account", "GET", "/v1/accounts/00000000-0000-7000-8000-000000000000/payments", "", nil, 404, "not_found"},
		{"non-numeric limit", "GET", "/v1/accounts/" + alice.ID + "/payments?limit=ten", "", nil, 400, "invalid_request"},
		{"zero limit", "GET", "/v1/accounts/" + alice.ID + "/payments?limit=0", "", nil, 400, "invalid_request"},
		{"limit above max", "GET", "/v1/accounts/" + alice.ID + "/payments?limit=101", "", nil, 400, "invalid_request"},
		{"malformed cursor", "GET", "/v1/accounts/" + alice.ID + "/payments?cursor=!!!", "", nil, 400, "invalid_request"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var e struct{ Code string }
			resp := c.do(tc.method, tc.path, tc.key, tc.body, &e)
			if resp.StatusCode != tc.status || e.Code != tc.code {
				t.Errorf("got %d %q, want %d %q", resp.StatusCode, e.Code, tc.status, tc.code)
			}
		})
	}
}

func TestListAccountPaymentsOverHTTP(t *testing.T) {
	t.Parallel()
	c := newClient(t)
	alice, bob := c.account("alice", 5_000), c.account("bob", 0)
	var made []string
	for i := range 3 {
		var p payment.Payment
		body := map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 100, "currency": "AED"}
		if resp := c.do("POST", "/v1/payments", fmt.Sprintf("order-%d", i), body, &p); resp.StatusCode != http.StatusCreated {
			t.Fatalf("create payment %d: status %d", i, resp.StatusCode)
		}
		made = append(made, p.ID)
	}

	var got []string
	path := "/v1/accounts/" + bob.ID + "/payments?limit=2"
	for pages := 0; ; pages++ {
		if pages == 3 {
			t.Fatal("pagination does not terminate")
		}
		var page payment.PaymentPage
		if resp := c.do("GET", path, "", nil, &page); resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s: status %d", path, resp.StatusCode)
		}
		for _, p := range page.Payments {
			got = append(got, p.ID)
		}
		if page.NextCursor == "" {
			break
		}
		path = "/v1/accounts/" + bob.ID + "/payments?limit=2&cursor=" + url.QueryEscape(page.NextCursor)
	}
	// Newest first: the reverse of creation order.
	want := []string{made[2], made[1], made[0]}
	if !slices.Equal(got, want) {
		t.Errorf("listed %v, want %v", got, want)
	}

	// An account with no payments gets an empty list, not null.
	carol := c.account("carol", 0)
	var raw map[string]json.RawMessage
	c.do("GET", "/v1/accounts/"+carol.ID+"/payments", "", nil, &raw)
	if string(raw["payments"]) != "[]" {
		t.Errorf("payments = %s, want []", raw["payments"])
	}
	if _, ok := raw["next_cursor"]; ok {
		t.Error("next_cursor present on the only page")
	}
}

// A request whose idempotency key is held by an unfinished request gets 409
// once the key wait timeout passes, rather than hanging.
func TestKeyInProgressReturnsConflict(t *testing.T) {
	t.Parallel()
	pool := testutil.NewDB(t)
	svc := payment.NewService(pool, "payments.events")
	svc.SetKeyWaitTimeout(100 * time.Millisecond)
	srv := httptest.NewServer(httpapi.New(svc, testutil.Logger(t), metrics.NewRegistry()))
	t.Cleanup(srv.Close)
	c := &client{t: t, srv: srv}
	alice, bob := c.account("alice", 100), c.account("bob", 0)

	ctx := context.Background()
	holder, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback(ctx) //nolint:errcheck // only cleanup
	if _, err := holder.Exec(ctx,
		`INSERT INTO idempotency_keys (key, request_hash) VALUES ('busy', 'in-flight')`); err != nil {
		t.Fatal(err)
	}

	var e struct{ Code string }
	resp := c.do("POST", "/v1/payments", "busy",
		map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 10, "currency": "AED"}, &e)
	if resp.StatusCode != http.StatusConflict || e.Code != "idempotency_key_in_progress" {
		t.Fatalf("got %d %q, want 409 %q", resp.StatusCode, e.Code, "idempotency_key_in_progress")
	}
}

func TestRefundLifecycleOverHTTP(t *testing.T) {
	t.Parallel()
	c := newClient(t)
	alice, bob := c.account("alice", 5_000), c.account("bob", 0)
	var p payment.Payment
	c.do("POST", "/v1/payments", "order-7", map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 1_000, "currency": "AED"}, &p)
	path := "/v1/payments/" + p.ID + "/refunds"
	body := map[string]any{"amount": 400, "reason": "damaged item"}

	var created payment.Refund
	resp := c.do("POST", path, "refund-7", body, &created)
	if resp.StatusCode != http.StatusCreated || resp.Header.Get(httpapi.HeaderReplayed) != "" {
		t.Fatalf("first request: status %d, replayed header %q", resp.StatusCode, resp.Header.Get(httpapi.HeaderReplayed))
	}
	if created.PaymentID != p.ID || created.Amount != 400 || created.Currency != "AED" ||
		created.Reason != "damaged item" || created.Status != payment.StatusCompleted {
		t.Fatalf("created refund = %+v", created)
	}

	var replay payment.Refund
	resp = c.do("POST", path, "refund-7", body, &replay)
	if resp.StatusCode != http.StatusOK || resp.Header.Get(httpapi.HeaderReplayed) != "true" {
		t.Fatalf("retry: status %d, replayed header %q", resp.StatusCode, resp.Header.Get(httpapi.HeaderReplayed))
	}
	if replay.ID != created.ID {
		t.Fatalf("retry returned refund %s, want %s", replay.ID, created.ID)
	}

	var fetched payment.Refund
	if resp := c.do("GET", "/v1/refunds/"+created.ID, "", nil, &fetched); resp.StatusCode != http.StatusOK || fetched.ID != created.ID {
		t.Fatalf("get refund: status %d, body %+v", resp.StatusCode, fetched)
	}
	var acc payment.Account
	if c.do("GET", "/v1/accounts/"+alice.ID, "", nil, &acc); acc.Balance != 4_400 {
		t.Errorf("alice balance = %d, want 4400", acc.Balance)
	}
	if c.do("GET", "/v1/accounts/"+bob.ID, "", nil, &acc); acc.Balance != 600 {
		t.Errorf("bob balance = %d, want 600", acc.Balance)
	}
}

// A refund the recipient can no longer cover is a decided outcome, created
// like any other refund, not an error.
func TestRejectedRefundIsCreatedOverHTTP(t *testing.T) {
	t.Parallel()
	c := newClient(t)
	alice, bob, carol := c.account("alice", 1_000), c.account("bob", 0), c.account("carol", 0)
	var p payment.Payment
	c.do("POST", "/v1/payments", "order-1", map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 500, "currency": "AED"}, &p)
	c.do("POST", "/v1/payments", "order-2", map[string]any{"from_account": bob.ID, "to_account": carol.ID, "amount": 500, "currency": "AED"}, nil)

	var r payment.Refund
	resp := c.do("POST", "/v1/payments/"+p.ID+"/refunds", "refund-1", map[string]any{"amount": 500}, &r)
	if resp.StatusCode != http.StatusCreated || r.Status != payment.StatusRejected || r.FailureReason != payment.ReasonInsufficientFunds {
		t.Fatalf("got status %d, refund %+v; want 201 rejected %s", resp.StatusCode, r, payment.ReasonInsufficientFunds)
	}
}

func TestRefundErrorResponses(t *testing.T) {
	t.Parallel()
	c := newClient(t)
	alice, bob := c.account("alice", 100), c.account("bob", 0)
	var done, declined payment.Payment
	c.do("POST", "/v1/payments", "pay-ok", map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 60, "currency": "AED"}, &done)
	c.do("POST", "/v1/payments", "pay-declined", map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 1_000, "currency": "AED"}, &declined)
	if done.Status != payment.StatusCompleted || declined.Status != payment.StatusRejected {
		t.Fatalf("setup: payments %s and %s", done.Status, declined.Status)
	}
	refunds := "/v1/payments/" + done.ID + "/refunds"
	unknown := "00000000-0000-7000-8000-000000000000"

	cases := []struct {
		name   string
		method string
		path   string
		key    string
		body   any
		status int
		code   string
	}{
		{"missing idempotency key", "POST", refunds, "", map[string]any{"amount": 10}, 400, "invalid_request"},
		{"non-positive amount", "POST", refunds, "r1", map[string]any{"amount": 0}, 400, "invalid_request"},
		{"nul in reason", "POST", refunds, "r6", map[string]any{"amount": 10, "reason": "dup\x00"}, 400, "invalid_request"},
		{"payment id in body", "POST", refunds, "r2", map[string]any{"payment_id": done.ID, "amount": 10}, 400, "invalid_json"},
		{"more than the payment", "POST", refunds, "r3", map[string]any{"amount": 61}, 422, "refund_exceeds_payment"},
		{"rejected payment", "POST", "/v1/payments/" + declined.ID + "/refunds", "r4", map[string]any{"amount": 10}, 422, "payment_not_refundable"},
		{"payment key reused for a refund", "POST", refunds, "pay-ok", map[string]any{"amount": 10}, 422, "idempotency_key_reused"},
		{"unknown payment", "POST", "/v1/payments/" + unknown + "/refunds", "r5", map[string]any{"amount": 10}, 404, "not_found"},
		{"unknown refund", "GET", "/v1/refunds/" + unknown, "", nil, 404, "not_found"},
		{"non-uuid refund", "GET", "/v1/refunds/abc", "", nil, 404, "not_found"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var e struct{ Code string }
			resp := c.do(tc.method, tc.path, tc.key, tc.body, &e)
			if resp.StatusCode != tc.status || e.Code != tc.code {
				t.Errorf("got %d %q, want %d %q", resp.StatusCode, e.Code, tc.status, tc.code)
			}
		})
	}
}

func TestAuthorizationLifecycleOverHTTP(t *testing.T) {
	t.Parallel()
	c := newClient(t)
	alice, bob := c.account("alice", 5_000), c.account("bob", 0)
	body := map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 1_200, "currency": "AED", "reference": "booking 9"}

	var held payment.Authorization
	resp := c.do("POST", "/v1/authorizations", "hold-9", body, &held)
	if resp.StatusCode != http.StatusCreated || resp.Header.Get(httpapi.HeaderReplayed) != "" {
		t.Fatalf("authorize: status %d, replayed header %q", resp.StatusCode, resp.Header.Get(httpapi.HeaderReplayed))
	}
	if held.Status != payment.AuthorizationAuthorized || held.Amount != 1_200 || held.ExpiresAt == nil {
		t.Fatalf("authorization = %+v", held)
	}

	var replay payment.Authorization
	resp = c.do("POST", "/v1/authorizations", "hold-9", body, &replay)
	if resp.StatusCode != http.StatusOK || resp.Header.Get(httpapi.HeaderReplayed) != "true" || replay.ID != held.ID {
		t.Fatalf("retry: status %d, replayed header %q, id %s want %s",
			resp.StatusCode, resp.Header.Get(httpapi.HeaderReplayed), replay.ID, held.ID)
	}

	// The held amount is out of the payer's balance and not yet the payee's.
	var acc payment.Account
	if c.do("GET", "/v1/accounts/"+alice.ID, "", nil, &acc); acc.Balance != 3_800 {
		t.Errorf("alice balance while held = %d, want 3800", acc.Balance)
	}

	path := "/v1/authorizations/" + held.ID
	var captured payment.Authorization
	resp = c.do("POST", path+"/capture", "", nil, &captured)
	if resp.StatusCode != http.StatusOK || resp.Header.Get(httpapi.HeaderReplayed) != "" {
		t.Fatalf("capture: status %d, replayed header %q", resp.StatusCode, resp.Header.Get(httpapi.HeaderReplayed))
	}
	if captured.Status != payment.AuthorizationCaptured || captured.PaymentID == "" || captured.ClosedAt == nil {
		t.Fatalf("captured authorization = %+v", captured)
	}

	var again payment.Authorization
	resp = c.do("POST", path+"/capture", "", nil, &again)
	if resp.StatusCode != http.StatusOK || resp.Header.Get(httpapi.HeaderReplayed) != "true" || again.PaymentID != captured.PaymentID {
		t.Fatalf("repeated capture: status %d, replayed header %q, payment %s want %s",
			resp.StatusCode, resp.Header.Get(httpapi.HeaderReplayed), again.PaymentID, captured.PaymentID)
	}

	var fetched payment.Authorization
	if resp := c.do("GET", path, "", nil, &fetched); resp.StatusCode != http.StatusOK || fetched.Status != payment.AuthorizationCaptured {
		t.Fatalf("get authorization: status %d, body %+v", resp.StatusCode, fetched)
	}
	var p payment.Payment
	if resp := c.do("GET", "/v1/payments/"+captured.PaymentID, "", nil, &p); resp.StatusCode != http.StatusOK ||
		p.Status != payment.StatusCompleted || p.Amount != 1_200 {
		t.Fatalf("captured payment: status %d, body %+v", resp.StatusCode, p)
	}
	if c.do("GET", "/v1/accounts/"+bob.ID, "", nil, &acc); acc.Balance != 1_200 {
		t.Errorf("bob balance after capture = %d, want 1200", acc.Balance)
	}
}

func TestVoidOverHTTP(t *testing.T) {
	t.Parallel()
	c := newClient(t)
	alice, bob := c.account("alice", 1_000), c.account("bob", 0)
	var held payment.Authorization
	c.do("POST", "/v1/authorizations", "hold-1", map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 700, "currency": "AED"}, &held)

	path := "/v1/authorizations/" + held.ID + "/void"
	var voided payment.Authorization
	resp := c.do("POST", path, "", nil, &voided)
	if resp.StatusCode != http.StatusOK || resp.Header.Get(httpapi.HeaderReplayed) != "" || voided.Status != payment.AuthorizationVoided {
		t.Fatalf("void: status %d, replayed header %q, authorization %+v", resp.StatusCode, resp.Header.Get(httpapi.HeaderReplayed), voided)
	}
	resp = c.do("POST", path, "", nil, &voided)
	if resp.StatusCode != http.StatusOK || resp.Header.Get(httpapi.HeaderReplayed) != "true" {
		t.Fatalf("repeated void: status %d, replayed header %q", resp.StatusCode, resp.Header.Get(httpapi.HeaderReplayed))
	}
	var acc payment.Account
	if c.do("GET", "/v1/accounts/"+alice.ID, "", nil, &acc); acc.Balance != 1_000 {
		t.Errorf("alice balance after void = %d, want 1000", acc.Balance)
	}
}

// A payer who cannot cover the hold gets a rejected authorization, created
// like any other, not an error.
func TestRejectedAuthorizationIsCreatedOverHTTP(t *testing.T) {
	t.Parallel()
	c := newClient(t)
	alice, bob := c.account("alice", 100), c.account("bob", 0)
	var a payment.Authorization
	resp := c.do("POST", "/v1/authorizations", "hold-big", map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 500, "currency": "AED"}, &a)
	if resp.StatusCode != http.StatusCreated || a.Status != payment.AuthorizationRejected || a.FailureReason != payment.ReasonInsufficientFunds {
		t.Fatalf("got status %d, authorization %+v; want 201 rejected %s", resp.StatusCode, a, payment.ReasonInsufficientFunds)
	}
}

func TestAuthorizationErrorResponses(t *testing.T) {
	t.Parallel()
	pool := testutil.NewDB(t)
	srv := httptest.NewServer(httpapi.New(payment.NewService(pool, "payments.events"), testutil.Logger(t), metrics.NewRegistry()))
	t.Cleanup(srv.Close)
	c := &client{t: t, srv: srv}
	alice, bob := c.account("alice", 1_000), c.account("bob", 0)
	hold := func(key string, amount int64) payment.Authorization {
		t.Helper()
		var a payment.Authorization
		c.do("POST", "/v1/authorizations", key, map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": amount, "currency": "AED"}, &a)
		return a
	}
	voided, rejected, stale := hold("h-voided", 10), hold("h-rejected", 5_000), hold("h-stale", 10)
	c.do("POST", "/v1/authorizations/"+voided.ID+"/void", "", nil, nil)
	c.do("POST", "/v1/payments", "pay-1", map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 1, "currency": "AED"}, nil)
	if _, err := pool.Exec(context.Background(),
		`UPDATE authorizations SET expires_at = now() - interval '1 minute' WHERE id = $1`, stale.ID); err != nil {
		t.Fatal(err)
	}
	if voided.Status != payment.AuthorizationAuthorized || rejected.Status != payment.AuthorizationRejected {
		t.Fatalf("setup: authorizations %s and %s", voided.Status, rejected.Status)
	}
	auth := func(a payment.Authorization, op string) string { return "/v1/authorizations/" + a.ID + "/" + op }
	unknown := "00000000-0000-7000-8000-000000000000"
	ok := map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 10, "currency": "AED"}

	cases := []struct {
		name   string
		method string
		path   string
		key    string
		body   any
		status int
		code   string
	}{
		{"missing idempotency key", "POST", "/v1/authorizations", "", ok, 400, "invalid_request"},
		{"unknown field", "POST", "/v1/authorizations", "a1", map[string]any{"amount": 1, "surprise": true}, 400, "invalid_json"},
		{"currency mismatch", "POST", "/v1/authorizations", "a2",
			map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 1, "currency": "USD"}, 422, "currency_mismatch"},
		{"payment key reused for an authorization", "POST", "/v1/authorizations", "pay-1", ok, 422, "idempotency_key_reused"},
		{"capture a voided hold", "POST", auth(voided, "capture"), "", nil, 422, "authorization_not_open"},
		{"void a rejected authorization", "POST", auth(rejected, "void"), "", nil, 422, "authorization_not_open"},
		{"capture past expiry", "POST", auth(stale, "capture"), "", nil, 422, "authorization_expired"},
		{"unknown authorization", "GET", "/v1/authorizations/" + unknown, "", nil, 404, "not_found"},
		{"non-uuid authorization", "GET", "/v1/authorizations/abc", "", nil, 404, "not_found"},
		{"capture an unknown authorization", "POST", "/v1/authorizations/" + unknown + "/capture", "", nil, 404, "not_found"},
		{"void an unknown authorization", "POST", "/v1/authorizations/" + unknown + "/void", "", nil, 404, "not_found"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var e struct{ Code string }
			resp := c.do(tc.method, tc.path, tc.key, tc.body, &e)
			if resp.StatusCode != tc.status || e.Code != tc.code {
				t.Errorf("got %d %q, want %d %q", resp.StatusCode, e.Code, tc.status, tc.code)
			}
		})
	}
}

// A payment's outbox event records the caller's traceparent; a malformed one
// is ignored without failing the request.
func TestTraceparentReachesOutbox(t *testing.T) {
	t.Parallel()
	pool := testutil.NewDB(t)
	srv := httptest.NewServer(httpapi.New(payment.NewService(pool, "payments.events"), testutil.Logger(t), metrics.NewRegistry()))
	t.Cleanup(srv.Close)
	c := &client{t: t, srv: srv}
	alice, bob := c.account("alice", 100), c.account("bob", 0)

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
			body, err := json.Marshal(map[string]any{"from_account": alice.ID, "to_account": bob.ID, "amount": 10, "currency": "AED"})
			if err != nil {
				t.Fatal(err)
			}
			req, err := http.NewRequest("POST", srv.URL+"/v1/payments", bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set(httpapi.HeaderIdempotencyKey, tc.name)
			for _, v := range tc.headers {
				req.Header.Add("traceparent", v)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			var p payment.Payment
			if err := json.NewDecoder(resp.Body).Decode(&p); err != nil || resp.StatusCode != http.StatusCreated {
				t.Fatalf("create payment: status %d, err %v", resp.StatusCode, err)
			}
			var got string
			if err := pool.QueryRow(context.Background(),
				`SELECT COALESCE(traceparent, '') FROM outbox_events WHERE msg_key = $1`, p.ID).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("outbox traceparent = %q, want %q", got, tc.want)
			}
		})
	}
}
