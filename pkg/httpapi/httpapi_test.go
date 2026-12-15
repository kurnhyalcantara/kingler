package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
	"github.com/kurnhyalcantara/kingler/pkg/errcatalog"
)

const bffID = "spiffe://cluster.local/ns/corporate-portal/sa/bff"

func testCatalog() errcatalog.Catalog {
	return errcatalog.Static{
		General: map[string]errcatalog.Message{
			DefaultSuccessCode:      {Title: "Success", Desc: "The request was processed successfully."},
			"ERR-LOGIN-001":         {Title: "Invalid Credentials", Desc: "The provided credentials are incorrect."},
			"ERR-REQUEST-003":       {Title: "Invalid Request", Desc: "Check the request."},
			DefaultSystemCode:       {Title: "System Error", Desc: "Try again later."},
			DefaultAccessDeniedCode: {Title: "Caller Not Allowed", Desc: "This caller may not use this API."},
		},
		Feature: map[string]map[string]errcatalog.Message{
			"POST /api/v1/auth/logout": {DefaultSuccessCode: {Title: "Logged Out", Desc: "The session has ended."}},
		},
	}
}

func testRenderer() Renderer {
	return Renderer{
		Catalog:              testCatalog(),
		TypeBaseURL:          "https://auth.bank.com/errors/",
		BadRequestCode:       "ERR-REQUEST-003",
		BadRequestClientCode: "01",
		HTTPOverride:         map[string]int{"ERR-RATE-001": http.StatusTooManyRequests},
	}
}

// newTestRouter wires the routes used by the tests behind NewRouter.
func newTestRouter(cfg RouterConfig) http.Handler {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	rend := cfg.Renderer
	r := NewRouter(cfg)
	r.Post("/api/v1/auth/login", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"data":{"access_token":"tok","expires_in":"900"}}`)
	})
	r.Post("/api/v1/auth/logout", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	r.Post("/api/v1/auth/locked", func(w http.ResponseWriter, req *http.Request) {
		rend.Error(w, req, apperror.Unauthenticated("locked").
			WithBiz("ERR-LOGIN-001", "02").
			WithData(map[string]string{"lockout_type": "TEMPORARY"}))
	})
	r.Get("/api/v1/fail", func(w http.ResponseWriter, req *http.Request) {
		rend.Error(w, req, errors.New("db down: secret dsn"))
	})
	r.Get("/api/v1/panic", func(http.ResponseWriter, *http.Request) { panic("boom") })
	r.Get("/api/v1/plain", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, "ok")
	})
	return r
}

func do(t *testing.T, h http.Handler, method, path string, header http.Header) (*http.Response, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	for k, v := range header {
		req.Header[k] = v
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	resp := rec.Result()

	body := map[string]any{}
	raw, _ := io.ReadAll(resp.Body)
	if strings.HasPrefix(resp.Header.Get("Content-Type"), "application/") {
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Fatalf("body is not JSON: %q", raw)
		}
	}
	return resp, body
}

func expect(t *testing.T, body map[string]any, want map[string]any) {
	t.Helper()
	for k, v := range want {
		if body[k] != v {
			t.Fatalf("body[%q] = %v, want %v (body=%v)", k, body[k], v, body)
		}
	}
}

func TestEnvelopeCompletesSuccessBody(t *testing.T) {
	h := newTestRouter(RouterConfig{Renderer: testRenderer()})
	resp, body := do(t, h, http.MethodPost, "/api/v1/auth/login", nil)

	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != JSONContentType {
		t.Fatalf("status=%d content-type=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	expect(t, body, map[string]any{"code": "00", "code_client": "00", "title": "Success", "detail": "The request was processed successfully."})
	data, _ := body["data"].(map[string]any)
	if data["access_token"] != "tok" {
		t.Fatalf("payload lost: %v", body)
	}
	if resp.Header.Get("x-request-id") == "" {
		t.Fatal("request id not echoed")
	}
}

func TestEnvelopeTurnsNoContentIntoEmptyData(t *testing.T) {
	h := newTestRouter(RouterConfig{Renderer: testRenderer()})
	resp, body := do(t, h, http.MethodPost, "/api/v1/auth/logout", nil)

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if data, ok := body["data"].(map[string]any); !ok || len(data) != 0 {
		t.Fatalf("data = %v, want {}", body["data"])
	}
	expect(t, body, map[string]any{"title": "Logged Out"}) // feature-scoped by route pattern
}

func TestEnvelopeLeavesNonJSONAlone(t *testing.T) {
	h := newTestRouter(RouterConfig{Renderer: testRenderer()})
	resp, _ := do(t, h, http.MethodGet, "/api/v1/plain", nil)
	raw, _ := io.ReadAll(resp.Body)
	if resp.Header.Get("Content-Type") != "text/plain" {
		t.Fatalf("non-JSON success was rewritten: %q %q", resp.Header.Get("Content-Type"), raw)
	}
}

func TestBusinessErrorIsProblemWithDataAndHTTP200(t *testing.T) {
	h := newTestRouter(RouterConfig{Renderer: testRenderer()})
	resp, body := do(t, h, http.MethodPost, "/api/v1/auth/locked", nil)

	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != ProblemContentType {
		t.Fatalf("status=%d content-type=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	expect(t, body, map[string]any{
		"type": "https://auth.bank.com/errors/ERR-LOGIN-001", "title": "Invalid Credentials",
		"instance": "/api/v1/auth/locked", "code": "ERR-LOGIN-001", "code_client": "02",
	})
	data, _ := body["data"].(map[string]any)
	if data["lockout_type"] != "TEMPORARY" {
		t.Fatalf("extra data missing: %v", body)
	}
	if _, has := body["status"]; has {
		t.Fatal("RFC 7807 status member must be omitted")
	}
}

func TestUncodedErrorIsSystemErrorWithoutLeaking(t *testing.T) {
	h := newTestRouter(RouterConfig{Renderer: testRenderer()})
	resp, body := do(t, h, http.MethodGet, "/api/v1/fail", nil)

	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	expect(t, body, map[string]any{"code": DefaultSystemCode, "code_client": DefaultSystemCode, "title": "System Error"})
	if strings.Contains(body["detail"].(string), "secret") {
		t.Fatal("internal error leaked")
	}
}

func TestPanicIsRecoveredAsSystemError(t *testing.T) {
	h := newTestRouter(RouterConfig{Renderer: testRenderer()})
	resp, body := do(t, h, http.MethodGet, "/api/v1/panic", nil)
	if resp.StatusCode != http.StatusInternalServerError || body["code"] != DefaultSystemCode {
		t.Fatalf("status=%d body=%v", resp.StatusCode, body)
	}
}

func TestUnroutedRequestsKeepRealStatus(t *testing.T) {
	h := newTestRouter(RouterConfig{Renderer: testRenderer()})
	if resp, body := do(t, h, http.MethodGet, "/nope", nil); resp.StatusCode != http.StatusNotFound || body["code"] != DefaultSystemCode {
		t.Fatalf("404: status=%d body=%v", resp.StatusCode, body)
	}
	if resp, _ := do(t, h, http.MethodGet, "/api/v1/auth/login", nil); resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("405: status=%d", resp.StatusCode)
	}
}

func TestRequestErrorUsesBadRequestCode(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", nil)
	testRenderer().RequestError(rec, req, errors.New("can't decode JSON body"))

	var body map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	if rec.Code != http.StatusOK || body["code"] != "ERR-REQUEST-003" || body["code_client"] != "01" {
		t.Fatalf("status=%d body=%v", rec.Code, body)
	}
}

func TestHTTPOverrideAndMask(t *testing.T) {
	rend := testRenderer()
	rend.Mask = map[string]string{"ERR-ACCT-INACTIVE": "ERR-LOGIN-001"}
	req := httptest.NewRequest(http.MethodPost, "/x", nil)

	rec := httptest.NewRecorder()
	rend.Error(rec, req, apperror.New(apperror.CodeInternal, "x").WithBiz("ERR-RATE-001", "04"))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("override: status = %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	rend.Error(rec, req, apperror.Unauthenticated("x").WithBiz("ERR-ACCT-INACTIVE", "02"))
	var body map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	if body["code"] != "ERR-LOGIN-001" || body["title"] != "Invalid Credentials" {
		t.Fatalf("mask: %v", body)
	}
}

func TestCallerAllowlist(t *testing.T) {
	h := newTestRouter(RouterConfig{Renderer: testRenderer(), Callers: CallerConfig{Allowed: []string{bffID}}})
	xfcc := func(uri string) http.Header {
		return http.Header{HeaderXFCC: {`By=spiffe://cluster.local/ns/auth/sa/auth;Hash=abc;Subject="";URI=` + uri}}
	}

	if resp, body := do(t, h, http.MethodPost, "/api/v1/auth/login", xfcc(bffID)); resp.StatusCode != http.StatusOK || body["code"] != "00" {
		t.Fatalf("allowed caller: status=%d body=%v", resp.StatusCode, body)
	}

	resp, body := do(t, h, http.MethodPost, "/api/v1/auth/login", xfcc("spiffe://cluster.local/ns/fraud/sa/fraud"))
	if resp.StatusCode != http.StatusForbidden || resp.Header.Get("Content-Type") != ProblemContentType {
		t.Fatalf("backend caller: status=%d", resp.StatusCode)
	}
	expect(t, body, map[string]any{"code": DefaultAccessDeniedCode, "title": "Caller Not Allowed"})

	if resp, _ := do(t, h, http.MethodPost, "/api/v1/auth/login", nil); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("missing XFCC must be rejected, got %d", resp.StatusCode)
	}
}

func TestCallerIDParsing(t *testing.T) {
	cases := map[string]string{
		`By=spiffe://a;URI=spiffe://b`:                       "spiffe://b",
		`By=spiffe://a;Subject="CN=x,O=y";URI=spiffe://b`:    "spiffe://b",
		`URI=spiffe://first,By=spiffe://a;URI=spiffe://last`: "spiffe://last",
		`By=spiffe://a;uri="spiffe://quoted"`:                "spiffe://quoted",
		`By=spiffe://a;Hash=abc`:                             "",
	}
	for header, want := range cases {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set(HeaderXFCC, header)
		if got := CallerID(req); got != want {
			t.Errorf("CallerID(%q) = %q, want %q", header, got, want)
		}
	}
}

func TestRouteFeatureUsesChiPattern(t *testing.T) {
	var got string
	r := chi.NewRouter()
	r.Get("/api/v1/devices/{device_id}", func(_ http.ResponseWriter, req *http.Request) { got = RouteFeature(req) })
	r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/v1/devices/dev_1", nil))
	if got != "GET /api/v1/devices/{device_id}" {
		t.Fatalf("feature = %q", got)
	}
}
