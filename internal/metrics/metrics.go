// Package metrics is a small, dependency-free metrics registry that serves
// the Prometheus text exposition format (version 0.0.4). It implements only
// what the simulator needs; see docs/adr/0006-dependency-free-metrics.md.
package metrics

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// ContentType is the media type of the text exposition format.
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

// DefaultLatencyBuckets are upper bounds in seconds, from 1ms to 10s.
var DefaultLatencyBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type collector interface {
	name() string
	write(w *bufio.Writer)
}

// Registry holds metrics and writes them in name order.
type Registry struct {
	mu         sync.Mutex
	collectors []collector
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{} }

func (r *Registry) register(c collector) {
	if !validName(c.name()) {
		panic(fmt.Sprintf("metrics: invalid metric name %q", c.name()))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, existing := range r.collectors {
		if existing.name() == c.name() {
			panic(fmt.Sprintf("metrics: %q registered twice", c.name()))
		}
	}
	r.collectors = append(r.collectors, c)
	slices.SortFunc(r.collectors, func(a, b collector) int { return strings.Compare(a.name(), b.name()) })
}

// WriteTo writes every registered metric in the text exposition format.
func (r *Registry) WriteTo(w io.Writer) (int64, error) {
	r.mu.Lock()
	collectors := slices.Clone(r.collectors)
	r.mu.Unlock()
	cw := &countingWriter{w: w}
	bw := bufio.NewWriter(cw)
	for _, c := range collectors {
		c.write(bw)
	}
	err := bw.Flush()
	return cw.n, err
}

// Handler serves the registry, for mounting at GET /metrics.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", ContentType)
		_, _ = r.WriteTo(w)
	})
}

// HistogramVec is a histogram partitioned by label values.
type HistogramVec struct {
	metricName string
	help       string
	labels     []string
	buckets    []float64

	mu     sync.Mutex
	series map[string]*histogram
}

type histogram struct {
	labelValues []string
	counts      []uint64 // per bucket, not cumulative
	count       uint64
	sum         float64
}

// NewHistogramVec registers a histogram. buckets are upper bounds and must be
// strictly increasing; the +Inf bucket is added automatically.
func (r *Registry) NewHistogramVec(name, help string, buckets []float64, labels ...string) *HistogramVec {
	if len(buckets) == 0 {
		panic("metrics: histogram needs at least one bucket")
	}
	for i, b := range buckets {
		if math.IsNaN(b) || math.IsInf(b, 0) || (i > 0 && b <= buckets[i-1]) {
			panic(fmt.Sprintf("metrics: buckets of %q must be finite and strictly increasing", name))
		}
	}
	checkLabels(name, labels)
	h := &HistogramVec{
		metricName: name,
		help:       help,
		labels:     slices.Clone(labels),
		buckets:    slices.Clone(buckets),
		series:     map[string]*histogram{},
	}
	r.register(h)
	return h
}

// Observe records v for the series with the given label values, which must
// match the registered label names in number and order.
func (h *HistogramVec) Observe(v float64, labelValues ...string) {
	key := seriesKey(h.metricName, h.labels, labelValues)
	h.mu.Lock()
	defer h.mu.Unlock()
	s, ok := h.series[key]
	if !ok {
		s = &histogram{labelValues: slices.Clone(labelValues), counts: make([]uint64, len(h.buckets))}
		h.series[key] = s
	}
	if i, _ := slices.BinarySearch(h.buckets, v); i < len(h.buckets) {
		s.counts[i]++
	}
	s.count++
	s.sum += v
}

func (h *HistogramVec) name() string { return h.metricName }

func (h *HistogramVec) write(w *bufio.Writer) {
	h.mu.Lock()
	defer h.mu.Unlock()
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s histogram\n", h.metricName, escapeHelp(h.help), h.metricName)
	keys := make([]string, 0, len(h.series))
	for k := range h.series {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		s := h.series[k]
		var cumulative uint64
		for i, upper := range h.buckets {
			cumulative += s.counts[i]
			fmt.Fprintf(w, "%s_bucket%s %d\n", h.metricName, labelSet(h.labels, s.labelValues, formatFloat(upper)), cumulative)
		}
		fmt.Fprintf(w, "%s_bucket%s %d\n", h.metricName, labelSet(h.labels, s.labelValues, "+Inf"), s.count)
		fmt.Fprintf(w, "%s_sum%s %s\n", h.metricName, labelSet(h.labels, s.labelValues, ""), formatFloat(s.sum))
		fmt.Fprintf(w, "%s_count%s %d\n", h.metricName, labelSet(h.labels, s.labelValues, ""), s.count)
	}
}

// CounterVec is a monotonically increasing counter partitioned by label
// values.
type CounterVec struct {
	metricName string
	help       string
	labels     []string

	mu     sync.Mutex
	series map[string]*counter
}

type counter struct {
	labelValues []string
	value       float64
}

// NewCounterVec registers a counter. By convention its name ends in _total.
func (r *Registry) NewCounterVec(name, help string, labels ...string) *CounterVec {
	checkLabels(name, labels)
	c := &CounterVec{
		metricName: name,
		help:       help,
		labels:     slices.Clone(labels),
		series:     map[string]*counter{},
	}
	r.register(c)
	return c
}

// Inc adds one to the series with the given label values.
func (c *CounterVec) Inc(labelValues ...string) { c.Add(1, labelValues...) }

// Add adds v, which must not be negative, to the series with the given label
// values. Add(0, ...) creates the series at zero, so it is exported before its
// first increment.
func (c *CounterVec) Add(v float64, labelValues ...string) {
	if v < 0 || math.IsNaN(v) {
		panic(fmt.Sprintf("metrics: counter %q cannot be decreased", c.metricName))
	}
	key := seriesKey(c.metricName, c.labels, labelValues)
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.series[key]
	if !ok {
		s = &counter{labelValues: slices.Clone(labelValues)}
		c.series[key] = s
	}
	s.value += v
}

func (c *CounterVec) name() string { return c.metricName }

func (c *CounterVec) write(w *bufio.Writer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n", c.metricName, escapeHelp(c.help), c.metricName)
	keys := make([]string, 0, len(c.series))
	for k := range c.series {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		s := c.series[k]
		fmt.Fprintf(w, "%s%s %s\n", c.metricName, labelSet(c.labels, s.labelValues, ""), formatFloat(s.value))
	}
}

// Gauge is a single value that can go up and down. It has no labels and is
// exported at zero until its first Set.
type Gauge struct {
	metricName string
	help       string

	mu    sync.Mutex
	value float64
}

// NewGauge registers a gauge.
func (r *Registry) NewGauge(name, help string) *Gauge {
	g := &Gauge{metricName: name, help: help}
	r.register(g)
	return g
}

// Set replaces the gauge's value.
func (g *Gauge) Set(v float64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.value = v
}

// Value returns the gauge's current value.
func (g *Gauge) Value() float64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.value
}

func (g *Gauge) name() string { return g.metricName }

func (g *Gauge) write(w *bufio.Writer) {
	g.mu.Lock()
	defer g.mu.Unlock()
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %s\n", g.metricName, escapeHelp(g.help), g.metricName, g.metricName, formatFloat(g.value))
}

// checkLabels panics on a label name that is invalid or reserved.
func checkLabels(metric string, labels []string) {
	for _, l := range labels {
		if !validName(l) || strings.HasPrefix(l, "__") || l == "le" {
			panic(fmt.Sprintf("metrics: invalid label name %q on %q", l, metric))
		}
	}
}

// seriesKey identifies a series by its label values, which must match the
// registered label names in number.
func seriesKey(metric string, labels, values []string) string {
	if len(values) != len(labels) {
		panic(fmt.Sprintf("metrics: %q takes %d label values, got %d", metric, len(labels), len(values)))
	}
	return strings.Join(values, "\xff")
}

// labelSet renders {a="x",b="y"} plus le when it is non-empty.
func labelSet(names, values []string, le string) string {
	if len(values) == 0 && le == "" {
		return ""
	}
	var b strings.Builder
	b.WriteByte('{')
	for i, v := range values {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(names[i])
		b.WriteString(`="`)
		b.WriteString(escapeLabelValue(v))
		b.WriteByte('"')
	}
	if le != "" {
		if len(values) > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`le="`)
		b.WriteString(le)
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

func formatFloat(v float64) string {
	switch {
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	case math.IsNaN(v):
		return "NaN"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

var helpEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`)

var labelValueEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)

func escapeHelp(s string) string { return helpEscaper.Replace(s) }

func escapeLabelValue(s string) string { return labelValueEscaper.Replace(s) }

// validName reports whether s matches [a-zA-Z_][a-zA-Z0-9_]*. Colons are
// reserved for recording rules, so they are not accepted here.
func validName(s string) bool {
	if s == "" {
		return false
	}
	for i, c := range s {
		letter := c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		if !letter && (i == 0 || c < '0' || c > '9') {
			return false
		}
	}
	return true
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}
