// Package telemetry memasang provider trace dan metrik OpenTelemetry.
package telemetry

import (
	"context"
	"errors"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
)

type Config struct {
	Service     string
	Env         string
	Version     string
	Endpoint    string
	SampleRatio float64
}

// Setup tetap membuat trace ID bila Endpoint kosong; hanya pengirimannya yang mati.
func Setup(ctx context.Context, cfg Config) (shutdown func(context.Context) error, err error) {
	res := resource.NewSchemaless(
		attribute.String("service.name", cfg.Service),
		attribute.String("service.version", cfg.Version),
		attribute.String("deployment.environment.name", cfg.Env),
	)
	traceOpts := []trace.TracerProviderOption{
		trace.WithResource(res),
		trace.WithSampler(trace.ParentBased(trace.TraceIDRatioBased(cfg.SampleRatio))),
	}
	metricOpts := []metric.Option{metric.WithResource(res)}

	if cfg.Endpoint != "" {
		var spans *otlptrace.Exporter
		spans, err = otlptracegrpc.New(ctx, otlptracegrpc.WithEndpoint(cfg.Endpoint), otlptracegrpc.WithInsecure())
		if err != nil {
			err = fmt.Errorf("telemetry: trace exporter: %w", err)
			return
		}
		var metrics *otlpmetricgrpc.Exporter
		metrics, err = otlpmetricgrpc.New(ctx, otlpmetricgrpc.WithEndpoint(cfg.Endpoint), otlpmetricgrpc.WithInsecure())
		if err != nil {
			err = errors.Join(fmt.Errorf("telemetry: metric exporter: %w", err), spans.Shutdown(ctx))
			return
		}
		traceOpts = append(traceOpts, trace.WithBatcher(spans))
		metricOpts = append(metricOpts, metric.WithReader(metric.NewPeriodicReader(metrics)))
	}

	tp := trace.NewTracerProvider(traceOpts...)
	mp := metric.NewMeterProvider(metricOpts...)
	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(mp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))

	shutdown = func(ctx context.Context) error {
		return errors.Join(tp.Shutdown(ctx), mp.Shutdown(ctx))
	}
	return
}
