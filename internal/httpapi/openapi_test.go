package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"mime"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/xeeshan16/payment-simulator/internal/httpapi"
	"github.com/xeeshan16/payment-simulator/internal/id"
	"github.com/xeeshan16/payment-simulator/internal/metrics"
	"github.com/xeeshan16/payment-simulator/internal/payment"
	"github.com/xeeshan16/payment-simulator/internal/testutil"
)

// The types below cover the part of OpenAPI 3.1 that openapi.json uses. The
// document is decoded with unknown fields disallowed, so it cannot use a
// keyword these tests would silently ignore.

type openAPIDoc struct {
	OpenAPI    string                           `json:"openapi"`
	Info       json.RawMessage                  `json:"info"`
	Servers    json.RawMessage                  `json:"servers"`
	Security   json.RawMessage                  `json:"security"`
	Paths      map[string]map[string]*operation `json:"paths"`
	Components struct {
		Parameters map[string]*parameter `json:"parameters"`
		Headers    map[string]*header    `json:"headers"`
		Responses  map[string]*response  `json:"responses"`
		Schemas    map[string]*schema    `json:"schemas"`
	} `json:"components"`
}

type operation struct {
	OperationID string       `json:"operationId"`
	Tags        []string     `json:"tags"`
	Summary     string       `json:"summary"`
	Description string       `json:"description"`
	Parameters  []*parameter `json:"parameters"`
	RequestBody *struct {
		Required bool                 `json:"required"`
		Content  map[string]mediaType `json:"content"`
	} `json:"requestBody"`
	Responses map[string]*response `json:"responses"`
}

type parameter struct {
	Ref         string  `json:"$ref"`
	Name        string  `json:"name"`
	In          string  `json:"in"`
	Required    bool    `json:"required"`
	Description string  `json:"description"`
	Schema      *schema `json:"schema"`
}

type header struct {
	Ref         string  `json:"$ref"`
	Description string  `json:"description"`
	Schema      *schema `json:"schema"`
}

type response struct {
	Ref         string               `json:"$ref"`
	Description string               `json:"description"`
	Headers     map[string]*header   `json:"headers"`
	Content     map[string]mediaType `json:"content"`
}

type mediaType struct {
	Schema *schema `json:"schema"`
}

type schema struct {
	Ref                  string             `json:"$ref"`
	Description          string             `json:"description"`
	Type                 string             `json:"type"`
	Format               string             `json:"format"`
	Enum                 []string           `json:"enum"`
	Pattern              string             `json:"pattern"`
	MinLength            *int               `json:"minLength"`
	MaxLength            *int               `json:"maxLength"`
	Minimum              *int64             `json:"minimum"`
	Maximum              *int64             `json:"maximum"`
	Default              any                `json:"default"`
	Items                *schema            `json:"items"`
	Properties           map[string]*schema `json:"properties"`
	Required             []string           `json:"required"`
	AdditionalProperties *bool              `json:"additionalProperties"`
}

var readSpec = sync.OnceValues(func() (*openAPIDoc, error) {
	b, err := os.ReadFile("openapi.json")
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var doc openAPIDoc
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	return &doc, nil
})

func loadSpec(t *testing.T) *openAPIDoc {
	t.Helper()
	doc, err := readSpec()
	if err != nil {
		t.Fatalf("openapi.json: %v", err)
	}
	return doc
}

// deref returns v, or the component its $ref names.
func deref[T any](components map[string]*T, kind, ref string, v *T) (*T, error) {
	if ref == "" {
		return v, nil
	}
	name, ok := strings.CutPrefix(ref, "#/components/"+kind+"/")
	if c := components[name]; ok && c != nil {
		return c, nil
	}
	return nil, fmt.Errorf("unresolved $ref %q", ref)
}

func (d *openAPIDoc) schema(s *schema) (*schema, error) {
	return deref(d.Components.Schemas, "schemas", s.Ref, s)
}

// operation finds the operation that serves method and path.
func (d *openAPIDoc) operation(method, path string) *operation {
	segments := strings.Split(path, "/")
	for template, ops := range d.Paths {
		if slices.EqualFunc(strings.Split(template, "/"), segments, func(want, got string) bool {
			return want == got || strings.HasPrefix(want, "{") && got != ""
		}) {
			return ops[strings.ToLower(method)]
		}
	}
	return nil
}

// validate checks a decoded JSON value (numbers as json.Number) against s. It
// rejects properties s does not list even where a client should accept them,
// because here one means the document is incomplete.
func (d *openAPIDoc) validate(s *schema, v any, at string) error {
	s, err := d.schema(s)
	if err != nil {
		return err
	}
	switch s.Type {
	case "object":
		obj, ok := v.(map[string]any)
		if !ok {
			return fmt.Errorf("%s: %v is not an object", at, v)
		}
		if s.Properties == nil {
			return nil
		}
		for _, name := range s.Required {
			if _, ok := obj[name]; !ok {
				return fmt.Errorf("%s: required property %q is missing", at, name)
			}
		}
		for name, pv := range obj {
			ps, ok := s.Properties[name]
			if !ok {
				return fmt.Errorf("%s: property %q is not documented", at, name)
			}
			if err := d.validate(ps, pv, at+"."+name); err != nil {
				return err
			}
		}
	case "array":
		items, ok := v.([]any)
		if !ok {
			return fmt.Errorf("%s: %v is not an array", at, v)
		}
		for i, item := range items {
			if err := d.validate(s.Items, item, fmt.Sprintf("%s[%d]", at, i)); err != nil {
				return err
			}
		}
	case "integer":
		n, ok := v.(json.Number)
		if !ok {
			return fmt.Errorf("%s: %v is not a number", at, v)
		}
		i, ok := new(big.Int).SetString(n.String(), 10)
		switch {
		case !ok:
			return fmt.Errorf("%s: %s is not an integer", at, n)
		case s.Minimum != nil && i.Cmp(big.NewInt(*s.Minimum)) < 0:
			return fmt.Errorf("%s: %s is below the minimum %d", at, n, *s.Minimum)
		case s.Maximum != nil && i.Cmp(big.NewInt(*s.Maximum)) > 0:
			return fmt.Errorf("%s: %s is above the maximum %d", at, n, *s.Maximum)
		}
	case "string":
		str, ok := v.(string)
		if !ok {
			return fmt.Errorf("%s: %v is not a string", at, v)
		}
		return validateString(s, str, at)
	default:
		return fmt.Errorf("%s: unsupported schema type %q", at, s.Type)
	}
	return nil
}

func validateString(s *schema, v, at string) error {
	switch s.Format {
	case "":
	case "uuid":
		if !id.Valid(v) {
			return fmt.Errorf("%s: %q is not a UUID", at, v)
		}
	case "date-time":
		if _, err := time.Parse(time.RFC3339, v); err != nil {
			return fmt.Errorf("%s: %q is not an RFC 3339 time", at, v)
		}
	default:
		return fmt.Errorf("%s: unsupported string format %q", at, s.Format)
	}
	if s.Enum != nil && !slices.Contains(s.Enum, v) {
		return fmt.Errorf("%s: %q is not one of %v", at, v, s.Enum)
	}
	if s.Pattern != "" && !regexp.MustCompile(s.Pattern).MatchString(v) {
		return fmt.Errorf("%s: %q does not match %s", at, v, s.Pattern)
	}
	n := utf8.RuneCountInString(v)
	if s.MinLength != nil && n < *s.MinLength || s.MaxLength != nil && n > *s.MaxLength {
		return fmt.Errorf("%s: length %d is out of range", at, n)
	}
	return nil
}

func (d *openAPIDoc) validateJSON(content map[string]mediaType, body []byte, at string) error {
	media, ok := content["application/json"]
	if !ok {
		return fmt.Errorf("%s: JSON is not documented", at)
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return fmt.Errorf("%s: %w", at, err)
	}
	return d.validate(media.Schema, v, at)
}

// checkExchange reports how one request and its response differ from the
// document. The request is checked only when it succeeded: a request the API
// accepts must be one the document allows.
func (d *openAPIDoc) checkExchange(req *http.Request, reqBody []byte, resp *http.Response, respBody []byte) error {
	op := d.operation(req.Method, req.URL.Path)
	if op == nil {
		return errors.New("the operation is not documented")
	}
	res, ok := op.Responses[fmt.Sprint(resp.StatusCode)]
	if !ok {
		return fmt.Errorf("status %d is not documented", resp.StatusCode)
	}
	res, err := deref(d.Components.Responses, "responses", res.Ref, res)
	if err != nil {
		return err
	}
	if ct, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type")); err != nil || ct != "application/json" {
		return fmt.Errorf("content type %q, want application/json", resp.Header.Get("Content-Type"))
	}
	if err := d.validateJSON(res.Content, respBody, "response"); err != nil {
		return err
	}
	if v := resp.Header.Get(httpapi.HeaderReplayed); v != "" {
		h, ok := res.Headers[httpapi.HeaderReplayed]
		if !ok {
			return fmt.Errorf("header %s is not documented", httpapi.HeaderReplayed)
		}
		if h, err = deref(d.Components.Headers, "headers", h.Ref, h); err != nil {
			return err
		}
		if err := d.validate(h.Schema, v, httpapi.HeaderReplayed); err != nil {
			return err
		}
	}
	if resp.StatusCode >= 300 {
		return nil
	}

	query := req.URL.Query()
	for _, p := range op.Parameters {
		p, err := deref(d.Components.Parameters, "parameters", p.Ref, p)
		if err != nil {
			return err
		}
		switch p.In {
		case "header":
			if p.Required && req.Header.Get(p.Name) == "" {
				return fmt.Errorf("accepted without the required header %s", p.Name)
			}
		case "query":
			delete(query, p.Name)
		}
	}
	if len(query) > 0 {
		return fmt.Errorf("query parameters %v are not documented", slices.Sorted(maps.Keys(query)))
	}
	if op.RequestBody == nil {
		if len(reqBody) > 0 {
			return errors.New("the request body is not documented")
		}
		return nil
	}
	return d.validateJSON(op.RequestBody.Content, reqBody, "request")
}

func TestOpenAPIListsEveryRoute(t *testing.T) {
	t.Parallel()
	var documented []string
	for path, ops := range loadSpec(t).Paths {
		for method := range ops {
			documented = append(documented, strings.ToUpper(method)+" "+path)
		}
	}
	served := httpapi.RoutePatterns(notFoundService{})
	slices.Sort(documented)
	slices.Sort(served)
	if !slices.Equal(documented, served) {
		t.Errorf("documented routes:\n%s\nserved routes:\n%s", strings.Join(documented, "\n"), strings.Join(served, "\n"))
	}
}

// Every schema lists exactly the JSON fields of the Go type it describes,
// with matching types. In responses, a field is required unless it is
// omitted when empty.
func TestOpenAPISchemasMatchTypes(t *testing.T) {
	t.Parallel()
	doc := loadSpec(t)
	for _, tc := range []struct {
		schema  string
		typ     reflect.Type
		request bool
	}{
		{"Account", reflect.TypeFor[payment.Account](), false},
		{"Payment", reflect.TypeFor[payment.Payment](), false},
		{"PaymentPage", reflect.TypeFor[payment.PaymentPage](), false},
		{"Refund", reflect.TypeFor[payment.Refund](), false},
		{"Authorization", reflect.TypeFor[payment.Authorization](), false},
		{"Error", httpapi.ErrorType, false},
		{"OpenAccountRequest", reflect.TypeFor[payment.OpenAccountRequest](), true},
		{"CreatePaymentRequest", reflect.TypeFor[payment.CreatePaymentRequest](), true},
		{"CreatePaymentRequest", reflect.TypeFor[payment.AuthorizePaymentRequest](), true},
		{"RefundRequest", httpapi.RefundBodyType, true},
	} {
		t.Run(tc.typ.Name(), func(t *testing.T) {
			s := doc.Components.Schemas[tc.schema]
			if s == nil {
				t.Fatalf("no schema %s", tc.schema)
			}
			// The API rejects unknown request fields; clients should
			// tolerate new response fields.
			if closed := s.AdditionalProperties != nil && !*s.AdditionalProperties; closed != tc.request {
				t.Errorf("additionalProperties false = %t, want %t", closed, tc.request)
			}
			var fields, always []string
			for i := range tc.typ.NumField() {
				f := tc.typ.Field(i)
				name, opts, _ := strings.Cut(f.Tag.Get("json"), ",")
				fields = append(fields, name)
				if opts == "" {
					always = append(always, name)
				}
				ps, ok := s.Properties[name]
				if !ok {
					continue // reported below
				}
				ps, err := doc.schema(ps)
				if err != nil {
					t.Fatal(err)
				}
				typ, format := jsonType(f.Type)
				if ps.Type != typ || format != "" && ps.Format != format {
					t.Errorf("%s is %s %s, want %s %s", name, ps.Type, ps.Format, typ, format)
				}
			}
			slices.Sort(fields)
			if props := slices.Sorted(maps.Keys(s.Properties)); !slices.Equal(props, fields) {
				t.Errorf("properties = %v, want %v", props, fields)
			}
			slices.Sort(always)
			if required := slices.Sorted(slices.Values(s.Required)); !tc.request && !slices.Equal(required, always) {
				t.Errorf("required = %v, want %v", required, always)
			}
		})
	}
}

// jsonType returns the schema type of a Go type, and its format where the Go
// type decides it.
func jsonType(t reflect.Type) (typ, format string) {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch {
	case t == reflect.TypeFor[time.Time]():
		return "string", "date-time"
	case t.Kind() == reflect.String:
		return "string", ""
	case t.Kind() == reflect.Int64:
		return "integer", "int64"
	case t.Kind() == reflect.Slice:
		return "array", ""
	}
	return "unsupported " + t.String(), ""
}

func TestOpenAPIStatusesMatchConstants(t *testing.T) {
	t.Parallel()
	schemas := loadSpec(t).Components.Schemas
	if got, want := schemas["Status"].Enum, []string{string(payment.StatusCompleted), string(payment.StatusRejected)}; !slices.Equal(got, want) {
		t.Errorf("Status = %v, want %v", got, want)
	}
	if got, want := schemas["AuthorizationStatus"].Enum, []string{
		string(payment.AuthorizationAuthorized), string(payment.AuthorizationRejected), string(payment.AuthorizationCaptured),
		string(payment.AuthorizationVoided), string(payment.AuthorizationExpired),
	}; !slices.Equal(got, want) {
		t.Errorf("AuthorizationStatus = %v, want %v", got, want)
	}
}

// failingService fails every payment with err.
type failingService struct {
	notFoundService
	err error
}

func (s failingService) CreatePayment(context.Context, string, payment.CreatePaymentRequest) (payment.Payment, bool, error) {
	return payment.Payment{}, false, s.err
}

// The documented error codes are exactly the ones the handlers return.
func TestOpenAPIListsEveryErrorCode(t *testing.T) {
	t.Parallel()
	doc := loadSpec(t)
	var returned []string
	post := func(err error, body string) {
		t.Helper()
		srv := httptest.NewServer(httpapi.New(failingService{err: err}, testutil.Logger(t), metrics.NewRegistry()))
		defer srv.Close()
		resp, postErr := http.Post(srv.URL+"/v1/payments", "application/json", strings.NewReader(body))
		if postErr != nil {
			t.Fatal(postErr)
		}
		defer resp.Body.Close()
		b, readErr := io.ReadAll(resp.Body)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if err := doc.checkExchange(resp.Request, []byte(body), resp, b); err != nil {
			t.Errorf("%s: %v", b, err)
		}
		var e struct{ Code string }
		if err := json.Unmarshal(b, &e); err != nil {
			t.Fatal(err)
		}
		returned = append(returned, e.Code)
	}
	post(nil, "not json")
	for _, err := range []error{
		&payment.ValidationError{Msg: "invalid"},
		payment.ErrNotFound,
		payment.ErrCurrencyMismatch,
		payment.ErrIdempotencyKeyReused,
		payment.ErrIdempotencyKeyInProgress,
		payment.ErrPaymentNotRefundable,
		payment.ErrRefundExceedsPayment,
		payment.ErrAuthorizationNotOpen,
		payment.ErrAuthorizationExpired,
		errors.New("unexpected"),
	} {
		post(err, "{}")
	}
	documented := slices.Sorted(slices.Values(doc.Components.Schemas["Error"].Properties["code"].Enum))
	slices.Sort(returned)
	if !slices.Equal(documented, returned) {
		t.Errorf("documented codes %v, returned codes %v", documented, returned)
	}
}

func TestOpenAPIIsServed(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(httpapi.New(notFoundService{}, testutil.Logger(t), metrics.NewRegistry()))
	t.Cleanup(srv.Close)
	want, err := os.ReadFile("openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	doc := loadSpec(t)
	for _, path := range []string{"/openapi.json", "/healthz"} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		got, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if err := doc.checkExchange(resp.Request, nil, resp, got); err != nil {
			t.Errorf("GET %s: %v", path, err)
		}
		if path == "/openapi.json" && !bytes.Equal(got, want) {
			t.Error("served document differs from openapi.json")
		}
	}
}
