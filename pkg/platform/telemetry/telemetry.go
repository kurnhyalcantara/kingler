// Package telemetry initializes OpenTelemetry tracing and metrics
// (Prometheus-exported) providers.
//
// Configuration uses functional options with sensible defaults:
//
//	tel, err := telemetry.New(ctx,
//		telemetry.WithService("my-service", "v1.2.3", "production"),
//		telemetry.WithEnabled(true),
//		telemetry.WithOTLPEndpoint("localhost:4317"),
//	)
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	otelprom "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.41.0"
)

// Config holds the telemetry settings.
type Config struct {
	Name         string
	Version      string
	Env          string
	Enabled      bool
	OTLPEndpoint string
	SampleRatio  float64
}

func defaultConfig() Config {
	return Config{
		OTLPEndpoint: "localhost:4317",
		SampleRatio:  1.0,
	}
}

// Option overrides a default Config value.
type Option func(*Config)

// WithService sets the resource attributes (service name, version, environment).
func WithService(name, version, env string) Option {
	return func(c *Config) {
		c.Name = name
		c.Version = version
		c.Env = env
	}
}

// WithEnabled toggles OTLP/gRPC trace export. Metrics are always available.
func WithEnabled(enabled bool) Option { return func(c *Config) { c.Enabled = enabled } }

// WithOTLPEndpoint sets the OTLP/gRPC trace export endpoint.
func WithOTLPEndpoint(endpoint string) Option { return func(c *Config) { c.OTLPEndpoint = endpoint } }

// WithSampleRatio sets the trace sampling ratio (0.0–1.0).
func WithSampleRatio(ratio float64) Option { return func(c *Config) { c.SampleRatio = ratio } }

// Telemetry holds the configured providers and the Prometheus scrape handler.
type Telemetry struct {
	tracerProvider *sdktrace.TracerProvider
	meterProvider  *sdkmetric.MeterProvider

	// MetricsHandler serves the Prometheus /metrics endpoint.
	MetricsHandler http.Handler
}

// New configures global OTel tracer/meter providers and W3C propagation.
// Traces are exported over OTLP/gRPC only when WithEnabled(true) is set;
// metrics are always available via the Prometheus handler.
func New(ctx context.Context, opts ...Option) (*Telemetry, error) {
	cfg := defaultConfig()
	for _, o := range opts {
		o(&cfg)
	}

	res, err := resource.Merge(resource.Default(), resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName(cfg.Name),
		semconv.ServiceVersion(cfg.Version),
		semconv.DeploymentEnvironmentNameKey.String(cfg.Env),
	))
	if err != nil {
		return nil, fmt.Errorf("telemetry: build resource: %w", err)
	}

	traceOpts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))),
	}
	if cfg.Enabled {
		exporter, err := otlptracegrpc.New(ctx,
			otlptracegrpc.WithEndpoint(cfg.OTLPEndpoint),
			otlptracegrpc.WithInsecure(),
		)
		if err != nil {
			return nil, fmt.Errorf("telemetry: create otlp exporter: %w", err)
		}
		traceOpts = append(traceOpts, sdktrace.WithBatcher(exporter))
	}
	tracerProvider := sdktrace.NewTracerProvider(traceOpts...)

	registry := prometheus.NewRegistry()
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	promExporter, err := otelprom.New(otelprom.WithRegisterer(registry))
	if err != nil {
		return nil, fmt.Errorf("telemetry: create prometheus exporter: %w", err)
	}
	meterProvider := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(promExporter),
	)

	otel.SetTracerProvider(tracerProvider)
	otel.SetMeterProvider(meterProvider)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))

	return &Telemetry{
		tracerProvider: tracerProvider,
		meterProvider:  meterProvider,
		MetricsHandler: promhttp.HandlerFor(registry, promhttp.HandlerOpts{}),
	}, nil
}

func (t *Telemetry) Shutdown(ctx context.Context) error {
	return errors.Join(
		t.tracerProvider.Shutdown(ctx),
		t.meterProvider.Shutdown(ctx),
	)
}
