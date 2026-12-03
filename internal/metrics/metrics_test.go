package metrics

import (
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func render(t *testing.T, r *Registry) string {
	t.Helper()
	var b strings.Builder
	n, err := r.WriteTo(&b)
	if err != nil {
		t.Fatal(err)
	}
	if int(n) != b.Len() {
		t.Fatalf("WriteTo reported %d bytes, wrote %d", n, b.Len())
	}
	return b.String()
}

func TestHistogramExposition(t *testing.T) {
	r := NewRegistry()
	h := r.NewHistogramVec("req_seconds", "Request latency.", []float64{0.1, 0.5}, "route", "code")
	h.Observe(0.05, "GET /a", "200")
	h.Observe(0.1, "GET /a", "200") // equal to a bound: counted in that bucket
	h.Observe(0.3, "GET /a", "200")
	h.Observe(2, "GET /a", "200") // above every bound: only +Inf
	h.Observe(0.2, "GET /a", "404")

	want := `# HELP req_seconds Request latency.
# TYPE req_seconds histogram
req_seconds_bucket{route="GET /a",code="200",le="0.1"} 2
req_seconds_bucket{route="GET /a",code="200",le="0.5"} 3
req_seconds_bucket{route="GET /a",code="200",le="+Inf"} 4
req_seconds_sum{route="GET /a",code="200"} 2.45
req_seconds_count{route="GET /a",code="200"} 4
req_seconds_bucket{route="GET /a",code="404",le="0.1"} 0
req_seconds_bucket{route="GET /a",code="404",le="0.5"} 1
req_seconds_bucket{route="GET /a",code="404",le="+Inf"} 1
req_seconds_sum{route="GET /a",code="404"} 0.2
req_seconds_count{route="GET /a",code="404"} 1
`
	if got := render(t, r); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestCounterExposition(t *testing.T) {
	r := NewRegistry()
	c := r.NewCounterVec("payments_total", "Payments by status.", "status")
	c.Add(0, "rejected") // exported at zero before its first increment
	c.Inc("completed")
	c.Inc("completed")
	c.Add(0.5, "completed")

	want := `# HELP payments_total Payments by status.
# TYPE payments_total counter
payments_total{status="completed"} 2.5
payments_total{status="rejected"} 0
`
	if got := render(t, r); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestCounterWithoutLabels(t *testing.T) {
	r := NewRegistry()
	r.NewCounterVec("x_total", "X.").Inc()
	want := "# HELP x_total X.\n# TYPE x_total counter\nx_total 1\n"
	if got := render(t, r); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestGaugeExposition(t *testing.T) {
	r := NewRegistry()
	g := r.NewGauge("lag_seconds", "Lag.")
	want := "# HELP lag_seconds Lag.\n# TYPE lag_seconds gauge\nlag_seconds 0\n"
	if got := render(t, r); got != want {
		t.Fatalf("before Set, got:\n%s\nwant:\n%s", got, want)
	}
	g.Set(12.5)
	g.Set(3.25) // a gauge can go down
	want = "# HELP lag_seconds Lag.\n# TYPE lag_seconds gauge\nlag_seconds 3.25\n"
	if got := render(t, r); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
	if v := g.Value(); v != 3.25 {
		t.Fatalf("Value() = %v, want 3.25", v)
	}
}

func TestHistogramWithoutLabels(t *testing.T) {
	r := NewRegistry()
	r.NewHistogramVec("x", "X.", []float64{1}).Observe(0.5)
	want := "# HELP x X.\n# TYPE x histogram\nx_bucket{le=\"1\"} 1\nx_bucket{le=\"+Inf\"} 1\nx_sum 0.5\nx_count 1\n"
	if got := render(t, r); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestEscaping(t *testing.T) {
	r := NewRegistry()
	r.NewHistogramVec("x", "line one\nback\\slash", []float64{1}, "v").Observe(1, "a\"b\\c\nd")
	got := render(t, r)
	if !strings.Contains(got, `# HELP x line one\nback\\slash`+"\n") {
		t.Errorf("help not escaped:\n%s", got)
	}
	if !strings.Contains(got, `x_count{v="a\"b\\c\nd"} 1`) {
		t.Errorf("label value not escaped:\n%s", got)
	}
}

func TestMetricsAreWrittenInNameOrder(t *testing.T) {
	r := NewRegistry()
	r.NewHistogramVec("zeta", "Z.", []float64{1})
	r.NewCounterVec("mid_total", "M.")
	r.NewHistogramVec("alpha", "A.", []float64{1})
	got := render(t, r)
	if a, m, z := strings.Index(got, "alpha"), strings.Index(got, "mid_total"), strings.Index(got, "zeta"); a > m || m > z {
		t.Fatalf("metrics out of order:\n%s", got)
	}
	// A histogram with no observations still has HELP and TYPE.
	if !strings.Contains(got, "# TYPE zeta histogram\n") {
		t.Fatalf("missing TYPE for empty histogram:\n%s", got)
	}
}

func TestHandler(t *testing.T) {
	r := NewRegistry()
	r.NewHistogramVec("x", "X.", []float64{1}).Observe(0.5)
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if ct := rec.Header().Get("Content-Type"); ct != ContentType {
		t.Errorf("Content-Type = %q, want %q", ct, ContentType)
	}
	if !strings.Contains(rec.Body.String(), "x_count 1\n") {
		t.Errorf("body:\n%s", rec.Body.String())
	}
}

func TestConcurrentObserve(t *testing.T) {
	r := NewRegistry()
	h := r.NewHistogramVec("x", "X.", DefaultLatencyBuckets, "k")
	c := r.NewCounterVec("y_total", "Y.", "k")
	g := r.NewGauge("z", "Z.")
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1000 {
				h.Observe(0.01, []string{"a", "b"}[w%2])
				c.Inc([]string{"a", "b"}[w%2])
				g.Set(float64(w))
			}
		}()
		wg.Add(1)
		go func() { defer wg.Done(); _ = render(t, r) }()
	}
	wg.Wait()
	got := render(t, r)
	for _, line := range []string{`x_count{k="a"} 4000`, `x_count{k="b"} 4000`, `y_total{k="a"} 4000`, `y_total{k="b"} 4000`} {
		if !strings.Contains(got, line) {
			t.Errorf("missing %q in:\n%s", line, got)
		}
	}
}

func TestRegistrationPanics(t *testing.T) {
	cases := map[string]func(r *Registry){
		"duplicate name": func(r *Registry) {
			r.NewHistogramVec("x", "", []float64{1})
			r.NewHistogramVec("x", "", []float64{1})
		},
		"invalid name":       func(r *Registry) { r.NewHistogramVec("1x", "", []float64{1}) },
		"no buckets":         func(r *Registry) { r.NewHistogramVec("x", "", nil) },
		"unsorted buckets":   func(r *Registry) { r.NewHistogramVec("x", "", []float64{1, 1}) },
		"reserved label le":  func(r *Registry) { r.NewHistogramVec("x", "", []float64{1}, "le") },
		"reserved label __":  func(r *Registry) { r.NewHistogramVec("x", "", []float64{1}, "__x") },
		"wrong label count":  func(r *Registry) { r.NewHistogramVec("x", "", []float64{1}, "a").Observe(1) },
		"infinite bucket":    func(r *Registry) { r.NewHistogramVec("x", "", []float64{1, math.Inf(1)}) },
		"invalid label name": func(r *Registry) { r.NewHistogramVec("x", "", []float64{1}, "a-b") },
		"counter and histogram share a name": func(r *Registry) {
			r.NewCounterVec("x", "")
			r.NewHistogramVec("x", "", []float64{1})
		},
		"counter label le":          func(r *Registry) { r.NewCounterVec("x_total", "", "le") },
		"counter wrong label count": func(r *Registry) { r.NewCounterVec("x_total", "", "a").Inc() },
		"counter decrease":          func(r *Registry) { r.NewCounterVec("x_total", "").Add(-1) },
		"gauge invalid name":        func(r *Registry) { r.NewGauge("x-y", "") },
		"gauge and counter share a name": func(r *Registry) {
			r.NewCounterVec("x", "")
			r.NewGauge("x", "")
		},
	}
	for name, f := range cases {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("expected a panic")
				}
			}()
			f(NewRegistry())
		})
	}
}
