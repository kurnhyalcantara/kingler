package httpapi

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/kurnhyalcantara/kingler/pkg/authuser"
)

func NewRouter(rd *Renderer, log *slog.Logger) *chi.Mux {
	r := chi.NewRouter()
	r.Use(otelhttp.NewMiddleware("http.server"), observe(log), recoverer(rd))
	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		rd.ErrorStatus(w, r, http.StatusNotFound, fmt.Errorf("no route for %s", r.URL.Path))
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		rd.ErrorStatus(w, r, http.StatusMethodNotAllowed, fmt.Errorf("%s not allowed", r.Method))
	})
	return r
}

// AuthenticatedUser mewajibkan konteks pengguna dari API Gateway.
func AuthenticatedUser(rd *Renderer) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			user, err := authuser.Parse(r.Header.Values(authuser.Header))
			if err != nil {
				rd.log.WarnContext(r.Context(), "rejected user context", "error", err)
				rd.ErrorStatus(w, r, http.StatusUnauthorized, err)
				return
			}
			next.ServeHTTP(w, r.WithContext(authuser.NewContext(r.Context(), user)))
		})
	}
}

func observe(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			next.ServeHTTP(ww, r)

			// Pola route baru diketahui setelah chi selesai mencocokkan request.
			route := routePattern(r)
			if route != "" {
				attr := attribute.String("http.route", route)
				span := trace.SpanFromContext(r.Context())
				span.SetName(r.Method + " " + route)
				span.SetAttributes(attr)
				labeler, _ := otelhttp.LabelerFromContext(r.Context())
				labeler.Add(attr)
			}
			log.InfoContext(r.Context(), "http request", "method", r.Method, "path", r.URL.Path,
				"route", route, "status", ww.Status(), "duration", time.Since(start))
		})
	}
}

func recoverer(rd *Renderer) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			defer func() {
				v := recover()
				if v == nil {
					return
				}
				cause, ok := v.(error)
				if ok && errors.Is(cause, http.ErrAbortHandler) {
					panic(v)
				}
				err := fmt.Errorf("panic: %v\n%s", v, debug.Stack())
				if ww.Status() == 0 {
					rd.Error(ww, r, err)
					return
				}
				rd.log.ErrorContext(r.Context(), "panic after the response started", "error", err)
			}()
			next.ServeHTTP(ww, r)
		})
	}
}
