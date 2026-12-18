// Package tracectx carries a caller's W3C trace context through the service.
// The simulator records no spans of its own yet, so it forwards the caller's
// traceparent unchanged, as the specification asks of such participants; the
// trace a client starts can then be followed across the outbox and Kafka.
// See https://www.w3.org/TR/trace-context/.
package tracectx

import (
	"context"
	"strings"
)

// Header is the trace context header name, the same over HTTP and Kafka.
const Header = "traceparent"

// Lengths of the traceparent fields, in hex digits.
const (
	versionLen = 2
	traceIDLen = 32
	spanIDLen  = 16
	flagsLen   = 2
	parentLen  = versionLen + 1 + traceIDLen + 1 + spanIDLen + 1 + flagsLen
)

// Parent is a valid traceparent value. The zero Parent means "no trace".
type Parent struct{ value string }

// Parse validates a traceparent header. A malformed value returns false and
// must be ignored rather than reported: tracing never fails a request.
func Parse(s string) (Parent, bool) {
	if len(s) < parentLen || s[2] != '-' || s[35] != '-' || s[52] != '-' {
		return Parent{}, false
	}
	version, traceID, spanID, flags := s[:2], s[3:35], s[36:52], s[53:55]
	if !isLowerHex(version) || !isLowerHex(traceID) || !isLowerHex(spanID) || !isLowerHex(flags) {
		return Parent{}, false
	}
	if version == "ff" || allZero(traceID) || allZero(spanID) {
		return Parent{}, false
	}
	// Version 00 is exactly these four fields; later versions may append more.
	if len(s) > parentLen && (version == "00" || s[parentLen] != '-') {
		return Parent{}, false
	}
	if version == "00" {
		return Parent{s}, true
	}
	// Of a later version only the fields version 00 defines are understood,
	// so the value is passed on as version 00 with just the sampled flag.
	sampled := "00"
	if strings.IndexByte("13579bdf", flags[1]) >= 0 {
		sampled = "01"
	}
	return Parent{"00-" + traceID + "-" + spanID + "-" + sampled}, true
}

// String returns the traceparent header value, or "" for the zero Parent.
func (p Parent) String() string { return p.value }

// TraceID returns the 32 hex digit trace id, or "" for the zero Parent.
func (p Parent) TraceID() string {
	if p.value == "" {
		return ""
	}
	return p.value[3:35]
}

type ctxKey struct{}

// NewContext returns ctx carrying p.
func NewContext(ctx context.Context, p Parent) context.Context {
	return context.WithValue(ctx, ctxKey{}, p)
}

// FromContext returns the Parent carried by ctx, or the zero Parent.
func FromContext(ctx context.Context) Parent {
	p, _ := ctx.Value(ctxKey{}).(Parent)
	return p
}

func isLowerHex(s string) bool {
	for i := range len(s) {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func allZero(s string) bool { return strings.Trim(s, "0") == "" }
