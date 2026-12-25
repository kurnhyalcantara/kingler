package logger

import (
	"bytes"
	"encoding/json"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

func TestLogCarriesServiceAndTrace(t *testing.T) {
	var out bytes.Buffer
	log, err := NewLogger(&out, Config{Level: "info", Format: "json", Service: "temtem", Env: "dev", Version: "v1"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2},
	}))
	log.DebugContext(ctx, "hidden")
	log.With("k", "v").InfoContext(ctx, "shown")

	var line map[string]any
	err = json.Unmarshal(out.Bytes(), &line)
	if err != nil {
		t.Fatalf("want exactly one JSON line, got %q: %v", out.String(), err)
	}
	want := map[string]any{
		"msg": "shown", "service": "temtem", "env": "dev", "version": "v1", "k": "v",
		"trace_id": trace.TraceID{1}.String(), "span_id": trace.SpanID{2}.String(),
	}
	for key, value := range want {
		if line[key] != value {
			t.Errorf("%s = %v, want %v", key, line[key], value)
		}
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	for _, cfg := range []Config{{Level: "loud", Format: "json"}, {Level: "info", Format: "xml"}} {
		_, err := NewLogger(&bytes.Buffer{}, cfg)
		if err == nil {
			t.Errorf("New(%+v) succeeded, want an error", cfg)
		}
	}
}

func TestDefaultsToInfoJSON(t *testing.T) {
	var out bytes.Buffer
	log, err := NewLogger(&out, Config{})
	if err != nil {
		t.Fatal(err)
	}
	log.Debug("hidden")
	log.Info("shown")
	if !json.Valid(out.Bytes()) {
		t.Errorf("want exactly one JSON line, got %q", out.String())
	}
}
