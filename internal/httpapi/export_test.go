package httpapi

import (
	"reflect"

	"github.com/xeeshan16/payment-simulator/internal/metrics"
)

// Unexported body types, for comparing the OpenAPI schemas with them.
var (
	RefundBodyType = reflect.TypeFor[refundBody]()
	ErrorType      = reflect.TypeFor[apiError]()
)

// RoutePatterns lists the patterns New registers.
func RoutePatterns(svc Service) []string {
	var patterns []string
	for _, rt := range (&handler{svc: svc}).routes(metrics.NewRegistry()) {
		patterns = append(patterns, rt.pattern)
	}
	return patterns
}
