// Package logger membuat slog.Logger yang menyertakan trace_id dan span_id.
package logger

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"log/slog"

	"go.opentelemetry.io/otel/trace"
)

type (
	Config struct {
		Level   string
		Format  string
		Service string
		Env     string
		Version string
	}

	traceHandler struct{ slog.Handler }
)

func (c *Config) applyDefaults() {
	c.Level = cmp.Or(c.Level, "info")
	c.Format = cmp.Or(c.Format, "json")
}

func NewLogger(w io.Writer, cfg Config) (log *slog.Logger, err error) {
	cfg.applyDefaults()
	var level slog.Level
	err = level.UnmarshalText([]byte(cfg.Level))
	if err != nil {
		err = fmt.Errorf("logger: %w", err)
		return
	}

	opts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	switch cfg.Format {
	case "json":
		handler = slog.NewJSONHandler(w, opts)
	case "text":
		handler = slog.NewTextHandler(w, opts)
	default:
		err = fmt.Errorf("logger: format must be json or text, got %q", cfg.Format)
		return
	}

	log = slog.New(traceHandler{handler}).With("service", cfg.Service, "env", cfg.Env, "version", cfg.Version)
	return
}

func (h traceHandler) Handle(ctx context.Context, rec slog.Record) error {
	sc := trace.SpanContextFromContext(ctx)
	if sc.IsValid() {
		rec = rec.Clone()
		rec.AddAttrs(slog.String("trace_id", sc.TraceID().String()), slog.String("span_id", sc.SpanID().String()))
	}
	return h.Handler.Handle(ctx, rec)
}

func (h traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return traceHandler{h.Handler.WithAttrs(attrs)}
}

func (h traceHandler) WithGroup(name string) slog.Handler {
	return traceHandler{h.Handler.WithGroup(name)}
}
