package tracectx_test

import (
	"context"
	"strings"
	"testing"

	"github.com/xeeshan16/payment-simulator/internal/tracectx"
)

const (
	traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	spanID  = "00f067aa0ba902b7"
	valid   = "00-" + traceID + "-" + spanID + "-01"
)

func TestParse(t *testing.T) {
	t.Parallel()
	cases := []struct{ name, in, want string }{
		{"sampled", valid, valid},
		{"not sampled", "00-" + traceID + "-" + spanID + "-00", "00-" + traceID + "-" + spanID + "-00"},
		{"later version", "01-" + traceID + "-" + spanID + "-03", valid},
		{"later version with extra fields", "cc-" + traceID + "-" + spanID + "-02-what", "00-" + traceID + "-" + spanID + "-00"},
		{"empty", "", ""},
		{"truncated", valid[:len(valid)-1], ""},
		{"version 00 with extra fields", valid + "-extra", ""},
		{"later version with trailing garbage", "01-" + traceID + "-" + spanID + "-01x", ""},
		{"forbidden version", "ff-" + traceID + "-" + spanID + "-01", ""},
		{"upper case", "00-" + strings.ToUpper(traceID) + "-" + spanID + "-01", ""},
		{"not hex", "00-" + strings.Repeat("g", 32) + "-" + spanID + "-01", ""},
		{"zero trace id", "00-" + strings.Repeat("0", 32) + "-" + spanID + "-01", ""},
		{"zero span id", "00-" + traceID + "-" + strings.Repeat("0", 16) + "-01", ""},
		{"wrong separator", strings.ReplaceAll(valid, "-", "_"), ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p, ok := tracectx.Parse(tc.in)
			if ok != (tc.want != "") || p.String() != tc.want {
				t.Fatalf("Parse(%q) = %q, %v; want %q", tc.in, p, ok, tc.want)
			}
			if ok && p.TraceID() != traceID {
				t.Errorf("TraceID() = %q, want %q", p.TraceID(), traceID)
			}
			if ok && p.SpanID() != spanID {
				t.Errorf("SpanID() = %q, want %q", p.SpanID(), spanID)
			}
		})
	}
}

func TestFlags(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]byte{
		"00-" + traceID + "-" + spanID + "-00": 0x00,
		"00-" + traceID + "-" + spanID + "-01": 0x01,
		"00-" + traceID + "-" + spanID + "-a3": 0xa3,
		"00-" + traceID + "-" + spanID + "-ff": 0xff,
	} {
		p, ok := tracectx.Parse(in)
		if !ok {
			t.Fatalf("Parse(%q) failed", in)
		}
		if got := p.Flags(); got != want {
			t.Errorf("Flags() of %q = %#x, want %#x", in, got, want)
		}
	}
	var zero tracectx.Parent
	if zero.SpanID() != "" || zero.Flags() != 0 {
		t.Errorf("zero Parent: SpanID() = %q, Flags() = %#x", zero.SpanID(), zero.Flags())
	}
}

func TestContextRoundTrip(t *testing.T) {
	t.Parallel()
	if p := tracectx.FromContext(context.Background()); p.String() != "" || p.TraceID() != "" {
		t.Fatalf("empty context carries %q", p)
	}
	want, _ := tracectx.Parse(valid)
	if got := tracectx.FromContext(tracectx.NewContext(context.Background(), want)); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
