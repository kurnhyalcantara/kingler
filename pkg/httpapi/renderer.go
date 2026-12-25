// Package httpapi memuat router, middleware, dan envelope respons REST.
package httpapi

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel/trace"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
	"github.com/kurnhyalcantara/kingler/pkg/errcatalog"
)

type (
	Catalog interface {
		Resolve(ctx context.Context, rc, feature string) errcatalog.Message
	}

	Renderer struct {
		catalog Catalog
		typeURL string
		log     *slog.Logger
	}

	HandlerFunc func(r *http.Request) (data any, err error)

	successBody struct {
		Code       string `json:"code"`
		ClientCode string `json:"code_client"`
		Title      string `json:"title"`
		Detail     string `json:"detail"`
		Data       any    `json:"data"`
	}

	errorBody struct {
		Code       string            `json:"code"`
		ClientCode string            `json:"code_client"`
		Title      string            `json:"title"`
		Detail     string            `json:"detail"`
		Type       string            `json:"type"`
		Instance   string            `json:"instance"`
		TraceID    string            `json:"trace_id,omitempty"`
		Data       map[string]string `json:"data,omitempty"`
	}
)

// NewRenderer memakai "about:blank" sebagai type bila typeURL kosong.
func NewRenderer(catalog Catalog, typeURL string, log *slog.Logger) *Renderer {
	return &Renderer{catalog: catalog, typeURL: strings.TrimRight(typeURL, "/"), log: log}
}

func (rd *Renderer) Handle(fn HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data, err := fn(r)
		if err != nil {
			rd.Error(w, r, err)
			return
		}
		rd.Success(w, r, data)
	}
}

func (rd *Renderer) Success(w http.ResponseWriter, r *http.Request, data any) {
	if data == nil {
		data = struct{}{}
	}
	msg := rd.catalog.Resolve(r.Context(), apperror.CodeSuccess, feature(r))
	body, err := json.Marshal(successBody{
		Code:       apperror.CodeSuccess,
		ClientCode: apperror.ClientCodeSuccess,
		Title:      msg.Title,
		Detail:     msg.Detail,
		Data:       data,
	})
	if err != nil {
		rd.Error(w, r, err)
		return
	}
	rd.write(w, r, http.StatusOK, "application/json", body)
}

func (rd *Renderer) Error(w http.ResponseWriter, r *http.Request, err error) {
	status := http.StatusOK
	switch apperror.From(err).Kind {
	case apperror.KindInternal:
		status = http.StatusInternalServerError
	case apperror.KindRateLimited:
		status = http.StatusTooManyRequests
	}
	rd.ErrorStatus(w, r, status, err)
}

// ErrorStatus dipakai untuk pengecualian status HTTP yang ditetapkan PRD modul.
func (rd *Renderer) ErrorStatus(w http.ResponseWriter, r *http.Request, status int, err error) {
	e := apperror.From(err)
	if status >= http.StatusInternalServerError {
		rd.log.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	}

	typeURL := "about:blank"
	if rd.typeURL != "" {
		typeURL = rd.typeURL + "/" + e.Code
	}
	msg := rd.catalog.Resolve(r.Context(), e.Code, feature(r))
	body, err := json.Marshal(errorBody{
		Code:       e.Code,
		ClientCode: e.ClientCode,
		Title:      msg.Title,
		Detail:     msg.Detail,
		Type:       typeURL,
		Instance:   r.URL.Path,
		TraceID:    traceID(r),
		Data:       e.Data,
	})
	if err != nil {
		rd.log.ErrorContext(r.Context(), "encode error response", "error", err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	rd.write(w, r, status, "application/problem+json", body)
}

func (rd *Renderer) write(w http.ResponseWriter, r *http.Request, status int, contentType string, body []byte) {
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(status)
	_, err := w.Write(body)
	if err != nil {
		rd.log.DebugContext(r.Context(), "write response", "error", err)
	}
}

func traceID(r *http.Request) string {
	sc := trace.SpanContextFromContext(r.Context())
	if sc.HasTraceID() {
		return sc.TraceID().String()
	}
	return r.Header.Get("X-Request-Id")
}

// feature memakai pola route, bukan path mentah, agar jumlah key cache katalog terbatas.
func feature(r *http.Request) string {
	route := routePattern(r)
	if route == "" {
		return ""
	}
	return r.Method + " " + route
}

func routePattern(r *http.Request) string {
	rctx := chi.RouteContext(r.Context())
	if rctx == nil {
		return ""
	}
	route := rctx.RoutePattern()
	if strings.HasSuffix(route, "*") {
		return ""
	}
	return route
}
