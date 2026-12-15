package httpapi

import (
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/trace"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
	"github.com/kurnhyalcantara/kingler/pkg/constants"
	"github.com/kurnhyalcantara/kingler/pkg/ctxutil"
	platjwt "github.com/kurnhyalcantara/kingler/pkg/platform/jwt"
)

// RequestID reads the incoming x-request-id (or generates one), stores it in
// the context, and echoes it back in the response headers.
func RequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(constants.HeaderRequestID)
		if id == "" {
			id = uuid.NewString()
		}
		w.Header().Set(constants.HeaderRequestID, id)
		next.ServeHTTP(w, r.WithContext(ctxutil.WithRequestID(r.Context(), id)))
	})
}

// Tracing starts an OpenTelemetry server span per request, using the global
// tracer provider and propagator, and names it after the chi route once the
// request has been routed.
func Tracing(next http.Handler) http.Handler {
	return otelhttp.NewHandler(next, "http.server",
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			return r.Method + " " + r.URL.Path
		}),
	)
}

// Logging emits one structured log line per request with method, route,
// status, duration, and request id.
func Logging(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			sw := &statusWriter{ResponseWriter: w}
			next.ServeHTTP(sw, r)

			status := sw.status
			if status == 0 {
				status = http.StatusOK
			}
			level := slog.LevelInfo
			if status >= http.StatusInternalServerError {
				level = slog.LevelError
			}
			log.LogAttrs(r.Context(), level, "http",
				slog.String("method", r.Method),
				slog.String("route", RouteFeature(r)),
				slog.Int("status", status),
				slog.Duration("duration", time.Since(start)),
				slog.String("request_id", ctxutil.RequestIDFrom(r.Context())),
			)
		})
	}
}

// Recovery converts panics into a system error so a single request cannot
// crash the process.
func Recovery(log *slog.Logger, rend Renderer) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				if rec := recover(); rec != nil {
					if rec == http.ErrAbortHandler {
						panic(rec)
					}
					log.ErrorContext(r.Context(), "panic recovered",
						slog.String("route", RouteFeature(r)),
						slog.Any("panic", rec),
						slog.String("stack", string(debug.Stack())),
					)
					rend.Error(w, r, apperror.Internal(nil))
				}
			}()
			next.ServeHTTP(w, r)
		})
	}
}

// Authenticate verifies the bearer access token and injects the caller
// Identity into the context. Mount it on the route group that needs it.
// A missing or invalid token is rendered with the given error, which should
// carry the business code for an invalid session (e.g. via WithBiz).
func Authenticate(tokens *platjwt.TokenManager, rend Renderer, rejected *apperror.Error) func(http.Handler) http.Handler {
	if rejected == nil {
		rejected = apperror.Unauthenticated("invalid or missing access token")
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h := r.Header.Get(constants.HeaderAuthorization)
			if !strings.HasPrefix(h, constants.BearerPrefix) {
				rend.Error(w, r, rejected)
				return
			}
			claims, err := tokens.VerifyAccessToken(strings.TrimPrefix(h, constants.BearerPrefix))
			if err != nil {
				rend.Error(w, r, rejected)
				return
			}
			ctx := ctxutil.WithIdentity(r.Context(), ctxutil.Identity{UserID: claims.UserID, SessionID: claims.SessionID})
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// statusWriter records the status code written by the handler.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (s *statusWriter) WriteHeader(status int) {
	if s.status == 0 {
		s.status = status
	}
	s.ResponseWriter.WriteHeader(status)
}

func (s *statusWriter) Write(p []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(p)
}

func (s *statusWriter) Unwrap() http.ResponseWriter { return s.ResponseWriter }

func spanTraceID(r *http.Request) string {
	if sc := trace.SpanContextFromContext(r.Context()); sc.HasTraceID() {
		return sc.TraceID().String()
	}
	return ""
}
