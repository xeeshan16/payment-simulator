package payment_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/xeeshan16/payment-simulator/internal/payment"
)

// listAll pages through an account's payments with the given page size and
// returns them in order, with the number of pages read.
func listAll(t *testing.T, svc *payment.Service, accountID string, limit int) ([]payment.Payment, int) {
	t.Helper()
	var all []payment.Payment
	cursor := ""
	for pages := 1; ; pages++ {
		page, err := svc.ListAccountPayments(context.Background(), payment.ListAccountPaymentsRequest{
			AccountID: accountID, Limit: limit, Cursor: cursor,
		})
		if err != nil {
			t.Fatalf("list page %d: %v", pages, err)
		}
		if len(page.Payments) > limit {
			t.Fatalf("page %d has %d payments, limit %d", pages, len(page.Payments), limit)
		}
		all = append(all, page.Payments...)
		if page.NextCursor == "" {
			return all, pages
		}
		if len(page.Payments) != limit {
			t.Fatalf("page %d has %d payments and a next cursor; only the last page may be short", pages, len(page.Payments))
		}
		if pages > 100 {
			t.Fatal("pagination does not terminate")
		}
		cursor = page.NextCursor
	}
}

// checkNewestFirst asserts payments are strictly ordered by (created_at, id)
// descending, which also rules out duplicates.
func checkNewestFirst(t *testing.T, ps []payment.Payment) {
	t.Helper()
	for i := 1; i < len(ps); i++ {
		prev, cur := ps[i-1], ps[i]
		if cur.CreatedAt.After(prev.CreatedAt) || (cur.CreatedAt.Equal(prev.CreatedAt) && cur.ID >= prev.ID) {
			t.Fatalf("payments %d and %d out of order: %s/%s then %s/%s",
				i-1, i, prev.CreatedAt, prev.ID, cur.CreatedAt, cur.ID)
		}
	}
}

func ids(ps []payment.Payment) []string {
	out := make([]string, len(ps))
	for i, p := range ps {
		out[i] = p.ID
	}
	slices.Sort(out)
	return out
}

func TestListAccountPaymentsPagesThroughSentAndReceived(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 1_000)
	carol := open(t, svc, "carol", "AED", 1_000)

	var want []payment.Payment
	for i := range 5 {
		want = append(want, pay(t, svc, fmt.Sprintf("a-to-b-%d", i), alice.ID, bob.ID, 10))
	}
	for i := range 2 {
		want = append(want, pay(t, svc, fmt.Sprintf("b-to-a-%d", i), bob.ID, alice.ID, 10))
	}
	rejected, _, err := svc.CreatePayment(ctx, "a-to-b-too-much", payment.CreatePaymentRequest{
		FromAccount: alice.ID, ToAccount: bob.ID, Amount: 1_000_000, Currency: "AED",
	})
	if err != nil {
		t.Fatalf("create payment: %v", err)
	}
	if rejected.Status != payment.StatusRejected {
		t.Fatalf("want a rejected payment, got %s", rejected.Status)
	}
	want = append(want, rejected)
	pay(t, svc, "c-to-b", carol.ID, bob.ID, 10) // not alice's

	for _, tc := range []struct {
		limit, pages int
	}{
		{limit: 3, pages: 3}, // 3 + 3 + 2
		{limit: 4, pages: 2}, // exact fit: the last full page has no cursor
		{limit: 8, pages: 1},
		{limit: payment.MaxPageSize, pages: 1},
	} {
		t.Run(fmt.Sprintf("limit=%d", tc.limit), func(t *testing.T) {
			got, pages := listAll(t, svc, alice.ID, tc.limit)
			if pages != tc.pages {
				t.Errorf("pages = %d, want %d", pages, tc.pages)
			}
			checkNewestFirst(t, got)
			if !slices.Equal(ids(got), ids(want)) {
				t.Errorf("listed %d payments, want alice's %d (sent, received and rejected)", len(got), len(want))
			}
			if first := got[0]; first.ID != rejected.ID || first.Status != payment.StatusRejected ||
				first.FailureReason != payment.ReasonInsufficientFunds {
				t.Errorf("newest payment = %+v, want the rejected one", first)
			}
		})
	}
	checkInvariants(t, pool)
}

func TestListAccountPaymentsBreaksTimestampTiesByID(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	var want []payment.Payment
	for i := range 5 {
		want = append(want, pay(t, svc, fmt.Sprintf("k%d", i), alice.ID, bob.ID, 10))
	}
	// Payments committed in the same microsecond share created_at; the id
	// must still give every payment exactly one place in the listing.
	if _, err := pool.Exec(context.Background(),
		`UPDATE payments SET created_at = '2026-01-01T00:00:00Z'`); err != nil {
		t.Fatal(err)
	}

	got, pages := listAll(t, svc, alice.ID, 2)
	if pages != 3 {
		t.Errorf("pages = %d, want 3", pages)
	}
	checkNewestFirst(t, got)
	if !slices.Equal(ids(got), ids(want)) {
		t.Errorf("listed %d payments, want %d", len(got), len(want))
	}
	checkInvariants(t, pool)
}

func TestListAccountPaymentsDefaultsAndEmptyAccount(t *testing.T) {
	t.Parallel()
	svc, pool := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)

	page, err := svc.ListAccountPayments(ctx, payment.ListAccountPaymentsRequest{AccountID: bob.ID})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if page.Payments == nil || len(page.Payments) != 0 || page.NextCursor != "" {
		t.Errorf("empty account page = %+v, want an empty, non-nil list and no cursor", page)
	}

	for i := range payment.DefaultPageSize + 1 {
		pay(t, svc, fmt.Sprintf("k%d", i), alice.ID, bob.ID, 1)
	}
	page, err = svc.ListAccountPayments(ctx, payment.ListAccountPaymentsRequest{AccountID: bob.ID})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(page.Payments) != payment.DefaultPageSize || page.NextCursor == "" {
		t.Errorf("default page: %d payments, cursor %q; want %d and a cursor",
			len(page.Payments), page.NextCursor, payment.DefaultPageSize)
	}
	checkInvariants(t, pool)
}

func TestListAccountPaymentsErrors(t *testing.T) {
	t.Parallel()
	svc, _ := setup(t)
	ctx := context.Background()
	alice := open(t, svc, "alice", "AED", 1_000)
	bob := open(t, svc, "bob", "AED", 0)
	for i := range 3 {
		pay(t, svc, fmt.Sprintf("k%d", i), alice.ID, bob.ID, 1)
	}
	first, err := svc.ListAccountPayments(ctx, payment.ListAccountPaymentsRequest{AccountID: alice.ID, Limit: 1})
	if err != nil || first.NextCursor == "" {
		t.Fatalf("first page: %+v, %v", first, err)
	}

	for _, tc := range []struct {
		name string
		req  payment.ListAccountPaymentsRequest
	}{
		{"unknown account", payment.ListAccountPaymentsRequest{AccountID: "00000000-0000-7000-8000-000000000000"}},
		{"unknown account with a valid cursor", payment.ListAccountPaymentsRequest{
			AccountID: "00000000-0000-7000-8000-000000000000", Cursor: first.NextCursor}},
		{"malformed account id", payment.ListAccountPaymentsRequest{AccountID: "not-a-uuid"}},
	} {
		if _, err := svc.ListAccountPayments(ctx, tc.req); !errors.Is(err, payment.ErrNotFound) {
			t.Errorf("%s: want ErrNotFound, got %v", tc.name, err)
		}
	}

	for _, tc := range []struct {
		name string
		req  payment.ListAccountPaymentsRequest
	}{
		{"negative limit", payment.ListAccountPaymentsRequest{AccountID: alice.ID, Limit: -1}},
		{"limit above max", payment.ListAccountPaymentsRequest{AccountID: alice.ID, Limit: payment.MaxPageSize + 1}},
		{"cursor not base64", payment.ListAccountPaymentsRequest{AccountID: alice.ID, Cursor: "!!!"}},
		{"cursor without separator", payment.ListAccountPaymentsRequest{AccountID: alice.ID, Cursor: "MTIz"}},
		{"cursor with a bad id", payment.ListAccountPaymentsRequest{AccountID: alice.ID, Cursor: "MTIzOnh5eg"}},
	} {
		var ve *payment.ValidationError
		if _, err := svc.ListAccountPayments(ctx, tc.req); !errors.As(err, &ve) {
			t.Errorf("%s: want a ValidationError, got %v", tc.name, err)
		}
	}
}
