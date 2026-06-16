// Package logger initializes the application-wide slog logger.
//
// Configuration uses functional options with sensible defaults:
//
//	log := logger.New(
//		logger.WithLevel("info"),
//		logger.WithFormat("json"),
//		logger.WithService("my-service", "v1.2.3", "production"),
//	)
package logger

import (
	"context"
	"log/slog"
	"os"

	"go.opentelemetry.io/otel/trace"
)

// Config holds the logger settings.
type Config struct {
	Level   string // debug | info | warn | error
	Format  string // json | text
	Name    string
	Version string
	Env     string
}

func defaultConfig() Config {
	return Config{Level: "info", Format: "json"}
}

// Option overrides a default Config value.
type Option func(*Config)

// WithLevel sets the minimum log level (debug|info|warn|error).
func WithLevel(level string) Option { return func(c *Config) { c.Level = level } }

// WithFormat selects the output format (json|text).
func WithFormat(format string) Option { return func(c *Config) { c.Format = format } }

// WithService stamps every record with the service name, version, and
// environment.
func WithService(name, version, env string) Option {
	return func(c *Config) {
		c.Name = name
		c.Version = version
		c.Env = env
	}
}

// New builds a slog.Logger from the given options and sets it as the default
// logger.
func New(opts ...Option) *slog.Logger {
	cfg := defaultConfig()
	for _, o := range opts {
		o(&cfg)
	}

	level := parseLevel(cfg.Level)

	var handler slog.Handler
	handlerOpts := &slog.HandlerOptions{Level: level}
	if cfg.Format == "text" {
		handler = slog.NewTextHandler(os.Stdout, handlerOpts)
	} else {
		handler = slog.NewJSONHandler(os.Stdout, handlerOpts)
	}

	logger := slog.New(&traceHandler{Handler: handler}).With(
		slog.String("service", cfg.Name),
		slog.String("version", cfg.Version),
		slog.String("env", cfg.Env),
	)
	slog.SetDefault(logger)
	return logger
}

func parseLevel(s string) slog.Level {
	switch s {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// traceHandler decorates records with the OpenTelemetry trace/span ids from
// the context so logs correlate with traces.
type traceHandler struct {
	slog.Handler
}

func (h *traceHandler) Handle(ctx context.Context, r slog.Record) error {
	if span := trace.SpanContextFromContext(ctx); span.IsValid() {
		r.AddAttrs(
			slog.String("trace_id", span.TraceID().String()),
			slog.String("span_id", span.SpanID().String()),
		)
	}
	return h.Handler.Handle(ctx, r)
}

func (h *traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &traceHandler{Handler: h.Handler.WithAttrs(attrs)}
}

func (h *traceHandler) WithGroup(name string) slog.Handler {
	return &traceHandler{Handler: h.Handler.WithGroup(name)}
}
