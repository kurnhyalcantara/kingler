package telemetry

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
)

func TestTraceIDExistsWithoutEndpoint(t *testing.T) {
	shutdown, err := Setup(t.Context(), Config{Service: "temtem"})
	if err != nil {
		t.Fatal(err)
	}
	_, span := otel.Tracer("test").Start(t.Context(), "op")
	defer span.End()
	if !span.SpanContext().HasTraceID() {
		t.Error("span has no trace ID")
	}
	err = shutdown(t.Context())
	if err != nil {
		t.Errorf("shutdown: %v", err)
	}
}

func TestSetupDoesNotWaitForTheCollector(t *testing.T) {
	shutdown, err := Setup(t.Context(), Config{Service: "temtem", Endpoint: "127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_ = shutdown(ctx)
}
