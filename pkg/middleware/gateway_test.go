package middleware

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/kurnhyalcantara/kingler/pkg/errcatalog"
)

// forward renders resp the way a generated gateway handler does: through a
// mux built from GatewayOptions, with the RPC method in the context.
func forward(t *testing.T, cfg GatewayConfig, resp proto.Message) (int, map[string]any) {
	t.Helper()
	mux := runtime.NewServeMux(GatewayOptions(cfg)...)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", nil)
	ctx, err := runtime.AnnotateContext(context.Background(), mux, req, testMethod,
		runtime.WithHTTPPathPattern("/api/v1/auth/login"))
	if err != nil {
		t.Fatalf("annotate: %v", err)
	}
	_, outbound := runtime.MarshalerForRequest(mux, req)
	rec := httptest.NewRecorder()
	runtime.ForwardResponseMessage(ctx, mux, outbound, rec, req, resp)

	body := map[string]any{}
	if e := json.Unmarshal(rec.Body.Bytes(), &body); e != nil {
		t.Fatalf("body is not JSON: %q", rec.Body.String())
	}
	return rec.Code, body
}

func successCatalog() errcatalog.Catalog {
	return errcatalog.Static{
		General: map[string]errcatalog.Message{
			DefaultSuccessCode: {Title: "Berhasil", Desc: "Permintaan berhasil diproses."},
		},
		Feature: map[string]map[string]errcatalog.Message{
			"/probopass.auth.v1.AuthService/Logout": {DefaultSuccessCode: {Title: "Logout berhasil", Desc: "Sesi telah diakhiri."}},
		},
	}
}

func TestGatewaySuccessEnvelopeWrapsResponseInData(t *testing.T) {
	resp, _ := structpb.NewStruct(map[string]any{"access_token": "tok", "expires_in": "900"})
	status, body := forward(t, GatewayConfig{Catalog: successCatalog()}, resp)

	if status != http.StatusOK {
		t.Fatalf("status = %d", status)
	}
	want := map[string]any{"code": "00", "code_client": "00", "title": "Berhasil", "detail": "Permintaan berhasil diproses."}
	for k, v := range want {
		if body[k] != v {
			t.Fatalf("body[%q] = %v, want %v (body=%v)", k, body[k], v, body)
		}
	}
	data, _ := body["data"].(map[string]any)
	if data["access_token"] != "tok" || data["expires_in"] != "900" {
		t.Fatalf("response not under data: %v", body)
	}
	if _, top := body["access_token"]; top {
		t.Fatalf("response fields must not be at the top level: %v", body)
	}
}

func TestGatewaySuccessEnvelopeEmptyMessageIsEmptyObject(t *testing.T) {
	_, body := forward(t, GatewayConfig{Catalog: successCatalog()}, &emptypb.Empty{})

	data, ok := body["data"].(map[string]any)
	if !ok || len(data) != 0 {
		t.Fatalf("data = %v, want {}", body["data"])
	}
}

func TestGatewaySuccessEnvelopeUsesFeatureScopedMessage(t *testing.T) {
	cfg := GatewayConfig{
		Catalog:     successCatalog(),
		FeatureType: func(string) string { return "/probopass.auth.v1.AuthService/Logout" },
	}
	_, body := forward(t, cfg, &emptypb.Empty{})

	if body["title"] != "Logout berhasil" {
		t.Fatalf("title = %v, want the feature-scoped message", body["title"])
	}
}

func TestGatewaySuccessEnvelopeWithoutCatalogUsesCode(t *testing.T) {
	_, body := forward(t, GatewayConfig{}, &emptypb.Empty{})

	if body["code"] != DefaultSuccessCode || body["code_client"] != DefaultSuccessCode ||
		body["title"] != DefaultSuccessCode || body["detail"] != "" {
		t.Fatalf("unexpected envelope: %v", body)
	}
}

func TestGatewaySuccessCodesAreConfigurable(t *testing.T) {
	_, body := forward(t, GatewayConfig{SuccessCode: "0000", SuccessClientCode: "00"}, &emptypb.Empty{})

	if body["code"] != "0000" || body["code_client"] != "00" {
		t.Fatalf("unexpected codes: %v", body)
	}
}
