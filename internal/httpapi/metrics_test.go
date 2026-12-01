package httpapi_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/xeeshan16/payment-simulator/internal/httpapi"
	"github.com/xeeshan16/payment-simulator/internal/metrics"
	"github.com/xeeshan16/payment-simulator/internal/payment"
	"github.com/xeeshan16/payment-simulator/internal/testutil"
)

// notFoundService answers every lookup with ErrNotFound; it needs no database.
type notFoundService struct{}

func (notFoundService) OpenAccount(context.Context, payment.OpenAccountRequest) (payment.Account, error) {
	return payment.Account{}, payment.ErrNotFound
}

func (notFoundService) GetAccount(context.Context, string) (payment.Account, error) {
	return payment.Account{}, payment.ErrNotFound
}

func (notFoundService) CreatePayment(context.Context, string, payment.CreatePaymentRequest) (payment.Payment, bool, error) {
	return payment.Payment{}, false, payment.ErrNotFound
}

func (notFoundService) GetPayment(context.Context, string) (payment.Payment, error) {
	return payment.Payment{}, payment.ErrNotFound
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(body)
}

func TestRequestLatencyIsExposedByRoutePattern(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(httpapi.New(notFoundService{}, testutil.Logger(t), metrics.NewRegistry()))
	t.Cleanup(srv.Close)

	for _, path := range []string{"/healthz", "/v1/payments/a", "/v1/payments/b", "/no/such/path"} {
		get(t, srv.URL+path)
	}

	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics: status %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != metrics.ContentType {
		t.Errorf("Content-Type = %q, want %q", ct, metrics.ContentType)
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	body := string(b)

	for _, line := range []string{
		"# TYPE paysim_http_request_duration_seconds histogram",
		`paysim_http_request_duration_seconds_count{route="GET /healthz",code="200"} 1`,
		// Both payment ids share one series: the label is the pattern, not the path.
		`paysim_http_request_duration_seconds_count{route="GET /v1/payments/{id}",code="404"} 2`,
		`paysim_http_request_duration_seconds_count{route="unmatched",code="404"} 1`,
		`paysim_http_request_duration_seconds_bucket{route="GET /healthz",code="200",le="+Inf"} 1`,
	} {
		if !strings.Contains(body, line+"\n") {
			t.Errorf("missing %q in:\n%s", line, body)
		}
	}
	if strings.Contains(body, "/v1/payments/a") {
		t.Errorf("raw path leaked into a label:\n%s", body)
	}
}

func TestMethodNotAllowedIsUnmatched(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(httpapi.New(notFoundService{}, testutil.Logger(t), metrics.NewRegistry()))
	t.Cleanup(srv.Close)

	resp, err := http.Post(srv.URL+"/healthz", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST /healthz: status %d, want 405", resp.StatusCode)
	}
	_, body := get(t, srv.URL+"/metrics")
	if want := `paysim_http_request_duration_seconds_count{route="unmatched",code="405"} 1`; !strings.Contains(body, want+"\n") {
		t.Errorf("missing %q in:\n%s", want, body)
	}
}
