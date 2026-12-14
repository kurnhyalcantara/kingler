package middleware

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
	"github.com/kurnhyalcantara/kingler/pkg/errcatalog"
)

const testMethod = "/probopass.auth.v1.AuthService/Login"

// run pushes err through the AppError interceptor and returns the resulting
// gRPC error, exactly as the gateway would receive it.
func run(t *testing.T, err error) error {
	t.Helper()
	_, got := AppError()(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: testMethod},
		func(context.Context, any) (any, error) { return nil, err })
	return got
}

func TestAppErrorMapsCategoryAndAttachesBizDetail(t *testing.T) {
	err := run(t, apperror.Unauthenticated("invalid credentials").
		WithBiz("ERR-LOGIN-001", "BACK").
		WithData(map[string]string{"lockout_type": "TEMPORARY"}))

	st := status.Convert(err)
	if st.Code() != codes.Unauthenticated || st.Message() != "invalid credentials" {
		t.Fatalf("unexpected status: %v", st)
	}
	var info *errdetails.ErrorInfo
	for _, d := range st.Details() {
		if i, ok := d.(*errdetails.ErrorInfo); ok {
			info = i
		}
	}
	if info == nil {
		t.Fatal("ErrorInfo detail missing")
	}
	if info.Reason != "ERR-LOGIN-001" || info.Metadata[MetaClientCode] != "BACK" ||
		info.Metadata[MetaFeature] != testMethod || info.Metadata["lockout_type"] != "TEMPORARY" {
		t.Fatalf("unexpected ErrorInfo: %+v", info)
	}
}

func TestAppErrorWithoutBizHasNoDetail(t *testing.T) {
	st := status.Convert(run(t, apperror.NotFound("missing")))
	if st.Code() != codes.NotFound || len(st.Details()) != 0 {
		t.Fatalf("unexpected status: %v details=%v", st, st.Details())
	}
}

func TestAppErrorHidesUnknownErrors(t *testing.T) {
	st := status.Convert(run(t, errors.New("sql: connection refused to 10.0.0.5")))
	if st.Code() != codes.Internal || st.Message() != "internal error" {
		t.Fatalf("internals leaked: %v", st)
	}
}

func TestAppErrorPassesThroughStatusErrors(t *testing.T) {
	orig := status.Error(codes.DeadlineExceeded, "slow")
	if got := run(t, orig); got != orig {
		t.Fatalf("status error must pass through, got %v", got)
	}
}

// render sends err through the gateway error handler and decodes the body.
func render(t *testing.T, cfg GatewayConfig, err error) (int, map[string]any) {
	t.Helper()
	status, _, body := renderFull(t, cfg, "/api/v1/auth/login", nil, err)
	return status, body
}

func renderFull(t *testing.T, cfg GatewayConfig, path string, header http.Header, err error) (int, http.Header, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, nil)
	for k, v := range header {
		req.Header[k] = v
	}
	rec := httptest.NewRecorder()
	errorHandler(cfg.withDefaults())(context.Background(), nil, nil, rec, req, err)

	body := map[string]any{}
	if e := json.Unmarshal(rec.Body.Bytes(), &body); e != nil {
		t.Fatalf("body is not JSON: %q", rec.Body.String())
	}
	return rec.Code, rec.Header(), body
}

func testCatalog() errcatalog.Catalog {
	return errcatalog.Static{
		General: map[string]errcatalog.Message{
			"ERR-LOGIN-001":   {Title: "Login gagal", Desc: "Kredensial tidak valid"},
			"ERR-GENERIC":     {Title: "Gagal", Desc: "Terjadi kesalahan"},
			DefaultSystemCode: {Title: "Kesalahan sistem", Desc: "Silakan coba lagi nanti"},
		},
	}
}

func TestGatewayBusinessErrorIsProblemJSONWithHTTP200(t *testing.T) {
	err := run(t, apperror.Unauthenticated("x").WithBiz("ERR-LOGIN-001", "02"))
	status, hdr, body := renderFull(t, GatewayConfig{Catalog: testCatalog(), TypeBaseURL: "https://auth.bank.com/errors/"},
		"/api/v1/auth/login", nil, err)

	if status != http.StatusOK {
		t.Fatalf("status = %d, want 200", status)
	}
	if ct := hdr.Get("Content-Type"); ct != ProblemContentType {
		t.Fatalf("content type = %q", ct)
	}
	want := map[string]any{
		"type":        "https://auth.bank.com/errors/ERR-LOGIN-001",
		"title":       "Login gagal",
		"detail":      "Kredensial tidak valid",
		"instance":    "/api/v1/auth/login",
		"code":        "ERR-LOGIN-001",
		"code_client": "02",
	}
	for k, v := range want {
		if body[k] != v {
			t.Fatalf("body[%q] = %v, want %v (body=%v)", k, body[k], v, body)
		}
	}
	if _, has := body["status"]; has {
		t.Fatalf("RFC 7807 status member must be omitted: %v", body)
	}
	if _, leaked := body[MetaFeature]; leaked {
		t.Fatal("feature must not be rendered")
	}
}

func TestGatewayTypeIsAboutBlankWithoutBaseURL(t *testing.T) {
	_, body := render(t, GatewayConfig{}, run(t, apperror.Invalid("x").WithBiz("ERR-GENERIC", "01")))
	if body["type"] != "about:blank" {
		t.Fatalf("type = %v", body["type"])
	}
}

func TestGatewayWithoutCatalogUsesCodeAndMessage(t *testing.T) {
	_, body := render(t, GatewayConfig{}, run(t, apperror.Unauthenticated("bad credentials").WithBiz("ERR-LOGIN-001", "02")))
	if body["title"] != "ERR-LOGIN-001" || body["detail"] != "bad credentials" {
		t.Fatalf("body = %v", body)
	}
}

func TestGatewayClientCodeDefaultsToCode(t *testing.T) {
	_, body := render(t, GatewayConfig{}, run(t, apperror.Invalid("x").WithBiz("ERR-GENERIC", "")))
	if body["code_client"] != "ERR-GENERIC" {
		t.Fatalf("code_client = %v", body["code_client"])
	}
}

func TestGatewayTraceIDFromRequestIDHeader(t *testing.T) {
	_, _, body := renderFull(t, GatewayConfig{}, "/x", http.Header{"X-Request-Id": {"req-123"}},
		run(t, apperror.Invalid("x").WithBiz("ERR-GENERIC", "01")))
	if body["trace_id"] != "req-123" {
		t.Fatalf("trace_id = %v", body["trace_id"])
	}

	_, _, body = renderFull(t, GatewayConfig{}, "/x", nil, run(t, apperror.Invalid("x").WithBiz("ERR-GENERIC", "01")))
	if _, has := body["trace_id"]; has {
		t.Fatalf("trace_id must be omitted when unknown: %v", body)
	}
}

func TestGatewayRendersExtraDataUnderData(t *testing.T) {
	err := run(t, apperror.New(apperror.CodePermissionDenied, "x").
		WithBiz("ERR-LOGIN-001", "02").
		WithData(map[string]string{"lockout_type": "PERMANENT", "code": "spoof", "title": "spoof", MetaClientCode: "spoof"}))
	_, body := render(t, GatewayConfig{Catalog: testCatalog()}, err)

	data, _ := body["data"].(map[string]any)
	if data["lockout_type"] != "PERMANENT" {
		t.Fatalf("extra data missing from data: %v", body)
	}
	if _, top := body["lockout_type"]; top {
		t.Fatalf("extra data must not be rendered at the top level: %v", body)
	}
	if _, has := data[MetaClientCode]; has {
		t.Fatalf("code_client must not be repeated in data: %v", data)
	}
	if _, has := data[MetaFeature]; has {
		t.Fatalf("feature must not be rendered: %v", data)
	}
	if body["code"] != "ERR-LOGIN-001" || body["code_client"] != "02" || body["title"] != "Login gagal" {
		t.Fatalf("top-level fields were overridden: %v", body)
	}
}

func TestGatewayOmitsDataWithoutExtraFields(t *testing.T) {
	_, body := render(t, GatewayConfig{Catalog: testCatalog()}, run(t, apperror.Unauthenticated("x").WithBiz("ERR-LOGIN-001", "02")))
	if _, has := body["data"]; has {
		t.Fatalf("data must be omitted when the error has no extra fields: %v", body)
	}
}

func TestGatewayHTTPOverride(t *testing.T) {
	err := run(t, apperror.New(apperror.CodeInternal, "x").WithBiz("ERR-RATE-001", "01"))
	status, body := render(t, GatewayConfig{HTTPOverride: map[string]int{"ERR-RATE-001": http.StatusTooManyRequests}}, err)

	if status != http.StatusTooManyRequests || body["code"] != "ERR-RATE-001" {
		t.Fatalf("status=%d body=%v", status, body)
	}
}

func TestGatewayMaskReplacesCodeAndCatalogKey(t *testing.T) {
	err := run(t, apperror.Unauthenticated("x").WithBiz("ERR-ACCT-INACTIVE", "02"))
	_, body := render(t, GatewayConfig{
		Catalog: testCatalog(),
		Mask:    map[string]string{"ERR-ACCT-INACTIVE": "ERR-LOGIN-001"},
	}, err)

	if body["code"] != "ERR-LOGIN-001" || body["title"] != "Login gagal" {
		t.Fatalf("mask not applied: %v", body)
	}
}

type recordingCatalog struct{ feature, code string }

func (r *recordingCatalog) Lookup(_ context.Context, feature, code string) errcatalog.Message {
	r.feature, r.code = feature, code
	return errcatalog.Message{Title: "t", Desc: "d"}
}

func TestGatewayFeatureTypeMapsMethodForCatalog(t *testing.T) {
	rec := &recordingCatalog{}
	err := run(t, apperror.Invalid("x").WithBiz("ERR-GENERIC", "01"))

	render(t, GatewayConfig{Catalog: rec}, err)
	if rec.feature != testMethod {
		t.Fatalf("default feature = %q, want full method", rec.feature)
	}

	render(t, GatewayConfig{Catalog: rec, FeatureType: func(string) string { return "login" }}, err)
	if rec.feature != "login" {
		t.Fatalf("mapped feature = %q", rec.feature)
	}
}

func TestGatewayBadRequestCodeForUncodedInvalidArgument(t *testing.T) {
	cfg := GatewayConfig{Catalog: testCatalog(), BadRequestCode: "ERR-GENERIC", BadRequestClientCode: "01"}
	status, body := render(t, cfg, status.Error(codes.InvalidArgument, "invalid character '}'"))

	if status != http.StatusOK || body["code"] != "ERR-GENERIC" || body["code_client"] != "01" {
		t.Fatalf("status=%d body=%v", status, body)
	}
}

func TestGatewaySystemErrorUsesDefaultSystemCodeAndRealStatus(t *testing.T) {
	status, body := render(t, GatewayConfig{Catalog: testCatalog()}, run(t, errors.New("boom: connection refused")))

	if status != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", status)
	}
	if body["code"] != DefaultSystemCode || body["code_client"] != DefaultSystemCode || body["title"] != "Kesalahan sistem" {
		t.Fatalf("body = %v", body)
	}
	if s, _ := body["detail"].(string); strings.Contains(s, "connection refused") {
		t.Fatalf("internals leaked: %v", body)
	}
}

func TestGatewaySystemCodeIsConfigurable(t *testing.T) {
	status, body := render(t, GatewayConfig{SystemCode: "ERR-SYS-9", SystemClientCode: "99"},
		status.Error(codes.NotFound, "no such route"))

	if status != http.StatusNotFound || body["code"] != "ERR-SYS-9" || body["code_client"] != "99" {
		t.Fatalf("status=%d body=%v", status, body)
	}
}

func TestGatewayInvalidArgumentWithoutBadRequestCodeIsSystemError(t *testing.T) {
	status, body := render(t, GatewayConfig{}, status.Error(codes.InvalidArgument, "bad"))
	if status != http.StatusBadRequest || body["code"] != DefaultSystemCode {
		t.Fatalf("status=%d body=%v", status, body)
	}
}

func TestGatewayOptionsDefaultsWithoutConfig(t *testing.T) {
	if len(GatewayOptions()) == 0 {
		t.Fatal("expected default options")
	}
}
