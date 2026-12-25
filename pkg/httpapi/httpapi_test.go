package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
	"github.com/kurnhyalcantara/kingler/pkg/authuser"
	"github.com/kurnhyalcantara/kingler/pkg/errcatalog"
)

type fakeCatalog struct{}

func (fakeCatalog) Resolve(_ context.Context, rc, feature string) errcatalog.Message {
	return errcatalog.Message{Title: rc, Detail: feature}
}

func newRouter(logs *bytes.Buffer) (rd *Renderer, router *chi.Mux) {
	log := slog.New(slog.NewTextHandler(logs, nil))
	rd = NewRenderer(fakeCatalog{}, "https://temtem.bank.com/errors/", log)
	router = NewRouter(rd, log)
	return
}

func call(t *testing.T, h http.Handler, method, path string, header http.Header) (status int, body map[string]any) {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), method, path, nil)
	maps.Copy(req.Header, header)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	err := json.Unmarshal(rec.Body.Bytes(), &body)
	if err != nil {
		t.Fatalf("body %q: %v", rec.Body, err)
	}
	return rec.Code, body
}

func keys(m map[string]any) []string { return slices.Sorted(maps.Keys(m)) }

func TestSuccessEnvelope(t *testing.T) {
	rd, r := newRouter(&bytes.Buffer{})
	r.Get("/api/v1/example/{id}", rd.Handle(func(*http.Request) (data any, err error) { return }))

	status, body := call(t, r, http.MethodGet, "/api/v1/example/42", nil)
	if status != http.StatusOK || body["code"] != "00" || body["code_client"] != "00" {
		t.Errorf("status = %d, body = %v", status, body)
	}
	if body["detail"] != "GET /api/v1/example/{id}" {
		t.Errorf("catalog feature = %v, want the route pattern", body["detail"])
	}
	data, ok := body["data"].(map[string]any)
	if !ok || len(data) != 0 {
		t.Errorf("data = %v, want {}", body["data"])
	}
	if got := keys(body); !slices.Equal(got, []string{"code", "code_client", "data", "detail", "title"}) {
		t.Errorf("fields = %v", got)
	}
}

func TestErrorStatusAndBody(t *testing.T) {
	tests := map[string]struct {
		err    error
		status int
		code   string
	}{
		"business":     {apperror.New(apperror.KindNotFound, "ERR-X-001", "02"), 200, "ERR-X-001"},
		"business 401": {apperror.New(apperror.KindUnauthenticated, "ERR-LOGIN-001", "02"), 200, "ERR-LOGIN-001"},
		"rate limit":   {apperror.New(apperror.KindRateLimited, "ERR-X-002", "02"), 429, "ERR-X-002"},
		"unexpected":   {errors.New("secret detail"), 500, apperror.CodeSystem},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var logs bytes.Buffer
			rd, r := newRouter(&logs)
			r.Post("/api/v1/example", rd.Handle(func(*http.Request) (data any, err error) {
				err = tt.err
				return
			}))
			status, body := call(t, r, http.MethodPost, "/api/v1/example", http.Header{"X-Request-Id": {"req-1"}})
			if status != tt.status || body["code"] != tt.code {
				t.Errorf("status = %d, code = %v; want %d, %s", status, body["code"], tt.status, tt.code)
			}
			if body["type"] != "https://temtem.bank.com/errors/"+tt.code || body["instance"] != "/api/v1/example" {
				t.Errorf("type = %v, instance = %v", body["type"], body["instance"])
			}
			if body["trace_id"] != "req-1" {
				t.Errorf("trace_id = %v, want the X-Request-Id fallback", body["trace_id"])
			}
			for _, absent := range []string{"data", "status"} {
				if _, ok := body[absent]; ok {
					t.Errorf("body must not contain %q", absent)
				}
			}
			if tt.status == 500 {
				if strings.Contains(body["title"].(string)+body["detail"].(string), "secret") {
					t.Error("the cause leaked to the client")
				}
				if !strings.Contains(logs.String(), "secret detail") {
					t.Error("the cause was not logged")
				}
			}
		})
	}
}

func TestErrorData(t *testing.T) {
	rd, r := newRouter(&bytes.Buffer{})
	r.Get("/x", rd.Handle(func(*http.Request) (data any, err error) {
		err = apperror.New(apperror.KindInvalid, "ERR-X-001", "02").WithData(map[string]string{"lockout_type": "soft"})
		return
	}))
	_, body := call(t, r, http.MethodGet, "/x", nil)
	data, _ := body["data"].(map[string]any)
	if data["lockout_type"] != "soft" {
		t.Errorf("data = %v", body["data"])
	}
	if _, ok := body["trace_id"]; ok {
		t.Error("trace_id must be omitted without a trace or X-Request-Id")
	}
}

func TestUnknownRouteAndMethod(t *testing.T) {
	rd, r := newRouter(&bytes.Buffer{})
	r.Get("/x", rd.Handle(func(*http.Request) (data any, err error) { return }))
	for want, method := range map[int]string{404: http.MethodGet, 405: http.MethodPost} {
		path := "/x"
		if want == 404 {
			path = "/missing"
		}
		status, body := call(t, r, method, path, nil)
		if status != want || body["code"] != apperror.CodeSystem {
			t.Errorf("%s %s: status = %d, code = %v; want %d", method, path, status, body["code"], want)
		}
		if want == 404 && body["detail"] != "" {
			t.Errorf("feature = %v; a raw path must not reach the catalog", body["detail"])
		}
	}
}

func TestPanicBecomesSystemError(t *testing.T) {
	var logs bytes.Buffer
	_, r := newRouter(&logs)
	r.Get("/x", func(http.ResponseWriter, *http.Request) { panic("boom") })
	status, body := call(t, r, http.MethodGet, "/x", nil)
	if status != 500 || body["code"] != apperror.CodeSystem {
		t.Errorf("status = %d, body = %v", status, body)
	}
	if !strings.Contains(logs.String(), "boom") || !strings.Contains(logs.String(), "status=500") {
		t.Errorf("logs = %s", logs.String())
	}
}

func TestAuthenticatedUser(t *testing.T) {
	rd, r := newRouter(&bytes.Buffer{})
	r.With(AuthenticatedUser(rd)).Get("/me", rd.Handle(func(r *http.Request) (data any, err error) {
		user, _ := authuser.FromContext(r.Context())
		data = map[string]string{"identity_id": user.IdentityID}
		return
	}))

	valid := `{"identity_id":"identity_1"}`
	status, body := call(t, r, http.MethodGet, "/me", http.Header{authuser.Header: {valid}})
	data, _ := body["data"].(map[string]any)
	if status != 200 || data["identity_id"] != "identity_1" {
		t.Errorf("status = %d, body = %v", status, body)
	}

	for name, header := range map[string]http.Header{
		"missing":            {},
		"repeated":           {authuser.Header: {valid, valid}},
		"only Authorization": {"Authorization": {"Bearer token"}},
	} {
		status, body := call(t, r, http.MethodGet, "/me", header)
		if status != 401 || body["code"] != apperror.CodeSystem {
			t.Errorf("%s: status = %d, code = %v; want 401", name, status, body["code"])
		}
	}
}

func TestSpanUsesRoutePattern(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(trace.NewTracerProvider(trace.WithSpanProcessor(spans)))
	t.Cleanup(func() { otel.SetTracerProvider(previous) })

	rd, r := newRouter(&bytes.Buffer{})
	r.Get("/example/{id}", rd.Handle(func(*http.Request) (data any, err error) {
		err = errors.New("x")
		return
	}))
	_, body := call(t, r, http.MethodGet, "/example/42", http.Header{"X-Request-Id": {"req-1"}})

	ended := spans.Ended()
	if len(ended) != 1 || ended[0].Name() != "GET /example/{id}" {
		t.Fatalf("spans = %v", ended)
	}
	if body["trace_id"] != ended[0].SpanContext().TraceID().String() {
		t.Errorf("trace_id = %v, want the active trace", body["trace_id"])
	}
}
