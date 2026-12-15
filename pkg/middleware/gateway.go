package middleware

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/kurnhyalcantara/kingler/pkg/constants"
	"github.com/kurnhyalcantara/kingler/pkg/errcatalog"
)

const (
	// DefaultSystemCode is the business code rendered for errors that carry
	// none (unexpected failures, infrastructure errors, plain gRPC statuses).
	DefaultSystemCode = "ERR-SYSTEM-001"

	// DefaultSuccessCode is the code and code_client rendered on success.
	DefaultSuccessCode = "00"

	// ProblemContentType is the media type of error bodies (RFC 7807).
	ProblemContentType = "application/problem+json"
)

// GatewayConfig tunes how the gateway renders responses. The zero value is
// valid.
//
// Every successful response is wrapped in an envelope: code, code_client,
// title and detail at the top level, and the RPC response message under
// "data" ({} for an empty message).
//
// Every error is rendered as an RFC 7807 problem document, without the
// optional "status" member: type, title, detail, instance, plus code,
// code_client, trace_id, and the extra data of the error under "data"
// (omitted when there is none).
type GatewayConfig struct {
	// Catalog resolves title/detail for a code, the success code included.
	// Without one, title is the code and detail is the error message (empty
	// on success).
	Catalog errcatalog.Catalog
	// FeatureType maps the gRPC full method name to the catalog "type" used
	// for feature-scoped messages. Defaults to the full method name.
	FeatureType func(fullMethod string) string
	// TypeBaseURL prefixes the code to form the problem "type" URI, e.g.
	// "https://auth.bank.com/errors/". Empty renders "about:blank".
	TypeBaseURL string
	// BusinessStatus is the HTTP status for errors that carry a business
	// code. Defaults to 200 (the outcome is in the body).
	BusinessStatus int
	// HTTPOverride maps a business code to a specific HTTP status, for the
	// few codes that must keep a real status (e.g. 401, 429).
	HTTPOverride map[string]int
	// Mask maps a business code to the code shown to the client. Lookup of
	// title/detail uses the masked code. The original code is not rendered.
	Mask map[string]string
	// BadRequestCode, when set, is the business code rendered for an
	// InvalidArgument error that has no business code of its own (for
	// example a malformed JSON body rejected by the gateway itself).
	BadRequestCode string
	// BadRequestClientCode is the code_client rendered with BadRequestCode.
	BadRequestClientCode string
	// SystemCode is the code for errors without a business code. Defaults to
	// DefaultSystemCode. These keep the HTTP status derived from the gRPC
	// code (5xx stays 5xx).
	SystemCode string
	// SystemClientCode is the code_client for system errors. Empty means the
	// same as the code.
	SystemClientCode string
	// SuccessCode is the code rendered on success. Defaults to
	// DefaultSuccessCode.
	SuccessCode string
	// SuccessClientCode is the code_client rendered on success. Empty means
	// the same as SuccessCode.
	SuccessClientCode string
}

func (c GatewayConfig) withDefaults() GatewayConfig {
	if c.BusinessStatus == 0 {
		c.BusinessStatus = http.StatusOK
	}
	if c.SystemCode == "" {
		c.SystemCode = DefaultSystemCode
	}
	if c.SuccessCode == "" {
		c.SuccessCode = DefaultSuccessCode
	}
	if c.SuccessClientCode == "" {
		c.SuccessClientCode = c.SuccessCode
	}
	if c.FeatureType == nil {
		c.FeatureType = func(method string) string { return method }
	}
	return c
}

// GatewayOptions returns the ServeMux options shared by all features: the
// success envelope, RFC 7807 error rendering, snake_case JSON field names,
// and propagation of the authorization and x-request-id headers into gRPC
// metadata. Call it with no argument for the default configuration.
//
// Deprecated: serve REST with httpapi.NewRouter and render with
// httpapi.Renderer, which implements the same response contract without
// grpc-gateway.
func GatewayOptions(cfgs ...GatewayConfig) []runtime.ServeMuxOption {
	var cfg GatewayConfig
	if len(cfgs) > 0 {
		cfg = cfgs[0]
	}
	cfg = cfg.withDefaults()
	return []runtime.ServeMuxOption{
		runtime.WithForwardResponseRewriter(successEnvelope(cfg)),
		runtime.WithErrorHandler(errorHandler(cfg)),
		runtime.WithIncomingHeaderMatcher(headerMatcher),
		runtime.WithMarshalerOption(runtime.MIMEWildcard, &runtime.JSONPb{
			MarshalOptions:   protojson.MarshalOptions{UseProtoNames: true},
			UnmarshalOptions: protojson.UnmarshalOptions{DiscardUnknown: true},
		}),
	}
}

// responseBody is implemented by the wrappers grpc-gateway generates for
// routes with a response_body selector.
type responseBody interface {
	XXX_ResponseBody() any
}

// successEnvelope wraps each response message in the success envelope. The
// title and detail come from the catalog, scoped to the RPC's full method
// like error lookups. Server-streaming responses get one envelope per
// message.
func successEnvelope(cfg GatewayConfig) runtime.ForwardResponseRewriter {
	return func(ctx context.Context, resp proto.Message) (any, error) {
		var data any = resp
		if rb, ok := resp.(responseBody); ok {
			data = rb.XXX_ResponseBody()
		}

		title, detail := cfg.SuccessCode, ""
		if cfg.Catalog != nil {
			method, _ := runtime.RPCMethod(ctx)
			feature := ""
			if method != "" {
				feature = cfg.FeatureType(method)
			}
			msg := cfg.Catalog.Lookup(ctx, feature, cfg.SuccessCode)
			title, detail = msg.Title, msg.Desc
		}

		return map[string]any{
			"code":        cfg.SuccessCode,
			"code_client": cfg.SuccessClientCode,
			"title":       title,
			"detail":      detail,
			"data":        data,
		}, nil
	}
}

func errorHandler(cfg GatewayConfig) runtime.ErrorHandlerFunc {
	return func(ctx context.Context, _ *runtime.ServeMux, _ runtime.Marshaler, w http.ResponseWriter, r *http.Request, err error) {
		st := status.Convert(err)

		code, clientCode, meta, isBusiness := businessError(st)
		if !isBusiness && st.Code() == codes.InvalidArgument && cfg.BadRequestCode != "" {
			code, clientCode, isBusiness = cfg.BadRequestCode, cfg.BadRequestClientCode, true
		}

		httpStatus := runtime.HTTPStatusFromCode(st.Code())
		if isBusiness {
			httpStatus = cfg.BusinessStatus
			if s, ok := cfg.HTTPOverride[code]; ok {
				httpStatus = s
			}
			if masked, ok := cfg.Mask[code]; ok {
				code = masked
			}
		} else {
			code, clientCode = cfg.SystemCode, cfg.SystemClientCode
		}
		if clientCode == "" {
			clientCode = code
		}

		title, detail := code, st.Message()
		if cfg.Catalog != nil {
			msg := cfg.Catalog.Lookup(ctx, featureOf(cfg, meta), code)
			title, detail = msg.Title, msg.Desc
		}

		typeURI := "about:blank"
		if cfg.TypeBaseURL != "" {
			typeURI = cfg.TypeBaseURL + code
		}

		body := map[string]any{
			"type":        typeURI,
			"title":       title,
			"detail":      detail,
			"instance":    r.URL.Path,
			"code":        code,
			"code_client": clientCode,
		}
		if id := traceID(ctx, r); id != "" {
			body["trace_id"] = id
		}
		data := map[string]string{}
		for k, v := range meta {
			if k != MetaFeature && k != MetaClientCode {
				data[k] = v
			}
		}
		if len(data) > 0 {
			body["data"] = data
		}

		w.Header().Set("Content-Type", ProblemContentType)
		w.WriteHeader(httpStatus)
		_ = json.NewEncoder(w).Encode(body)
	}
}

func featureOf(cfg GatewayConfig, meta map[string]string) string {
	if method := meta[MetaFeature]; method != "" {
		return cfg.FeatureType(method)
	}
	return ""
}

// businessError extracts the business code from a status's ErrorInfo detail.
func businessError(st *status.Status) (code, clientCode string, meta map[string]string, ok bool) {
	for _, d := range st.Details() {
		if info, isInfo := d.(*errdetails.ErrorInfo); isInfo && info.GetReason() != "" {
			return info.GetReason(), info.GetMetadata()[MetaClientCode], info.GetMetadata(), true
		}
	}
	return "", "", nil, false
}

// traceID prefers the active OpenTelemetry trace, falling back to the
// caller-supplied request id.
func traceID(ctx context.Context, r *http.Request) string {
	if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
		return sc.TraceID().String()
	}
	return r.Header.Get(constants.HeaderRequestID)
}

func headerMatcher(key string) (string, bool) {
	switch strings.ToLower(key) {
	case constants.HeaderAuthorization, constants.HeaderRequestID:
		return strings.ToLower(key), true
	default:
		return runtime.DefaultHeaderMatcher(key)
	}
}
