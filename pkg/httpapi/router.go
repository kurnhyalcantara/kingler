package httpapi

import (
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
)

// RouterConfig configures NewRouter.
type RouterConfig struct {
	// Renderer renders the response contract. Its zero value is usable.
	Renderer Renderer
	// Logger receives request logs and recovered panics. Defaults to
	// slog.Default().
	Logger *slog.Logger
	// Callers, when Allowed is non-empty, installs CallerAllowlist on every
	// route. Leave it empty only for local development without a mesh.
	Callers CallerConfig
	// Tracing installs the OpenTelemetry server middleware.
	Tracing bool
	// Middlewares are appended after the defaults, closest to the handlers.
	Middlewares []func(http.Handler) http.Handler
}

// NewRouter returns a chi router with the shared middleware, outermost first:
// RequestID, Tracing (optional), Logging, Envelope, Recovery, CallerAllowlist
// (when configured), then cfg.Middlewares. Unrouted requests render as system
// errors with their real status (404, 405).
//
// Mount the generated handler on it, for an oapi-codegen strict server:
//
//	rend := httpapi.Renderer{Catalog: catalog, BadRequestCode: "ERR-REQUEST-003"}
//	r := httpapi.NewRouter(httpapi.RouterConfig{Renderer: rend, Logger: log})
//	strict := api.NewStrictHandlerWithOptions(impl, nil, api.StrictHTTPServerOptions{
//	    RequestErrorHandlerFunc:  rend.RequestError, // malformed body
//	    ResponseErrorHandlerFunc: rend.Error,        // errors returned by impl
//	})
//	api.HandlerWithOptions(strict, api.ChiServerOptions{
//	    BaseRouter:       r,
//	    ErrorHandlerFunc: rend.RequestError, // malformed path/query parameters
//	})
func NewRouter(cfg RouterConfig) chi.Router {
	rend := cfg.Renderer.Defaults()
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}

	r := chi.NewRouter()
	r.Use(RequestID)
	if cfg.Tracing {
		r.Use(Tracing)
	}
	r.Use(Logging(log), Envelope(rend), Recovery(log, rend))
	if len(cfg.Callers.Allowed) > 0 {
		callers := cfg.Callers
		if callers.Logger == nil {
			callers.Logger = log
		}
		r.Use(CallerAllowlist(callers, rend))
	}
	r.Use(cfg.Middlewares...)

	r.NotFound(rend.NotFound)
	r.MethodNotAllowed(rend.MethodNotAllowed)
	return r
}
