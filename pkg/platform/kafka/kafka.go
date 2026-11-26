// Package kafka initializes franz-go Kafka clients instrumented with
// OpenTelemetry (tracing + metrics through the global providers set by
// telemetry.New).
//
// Configuration is a single Config struct, the source of truth:
//
//	client, err := kafka.New(ctx, kafka.Config{
//		Brokers:  []string{"localhost:9092"},
//		ClientID: "my-service",
//	})
//
// Producing domain events should normally go through the outbox package rather
// than producing directly, so that database writes and events stay consistent.
package kafka

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/plugin/kotel"
)

// Config holds the Kafka client settings.
type Config struct {
	// Brokers are the seed brokers. Defaults to ["localhost:9092"].
	Brokers []string
	// ClientID identifies this client to the brokers, typically the service
	// name.
	ClientID string
	// TLS, when non-nil, enables TLS to the brokers.
	TLS *tls.Config
	// SASL, when non-nil, enables SASL authentication (see the
	// github.com/twmb/franz-go/pkg/sasl/... packages).
	SASL sasl.Mechanism
	// ProduceTimeout bounds how long a record may wait for delivery before
	// failing. Defaults to 10s.
	ProduceTimeout time.Duration
}

func (c Config) applyDefaults() Config {
	if len(c.Brokers) == 0 {
		c.Brokers = []string{"localhost:9092"}
	}
	if c.ProduceTimeout == 0 {
		c.ProduceTimeout = 10 * time.Second
	}
	return c
}

// options builds the base client options shared by producers and consumers.
func (c Config) options(tracerOpts ...kotel.TracerOpt) []kgo.Opt {
	if c.ClientID != "" {
		tracerOpts = append(tracerOpts, kotel.ClientID(c.ClientID))
	}
	tel := kotel.NewKotel(
		kotel.WithTracer(kotel.NewTracer(tracerOpts...)),
		kotel.WithMeter(kotel.NewMeter()),
	)

	opts := []kgo.Opt{
		kgo.SeedBrokers(c.Brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()), // idempotent producer is on by default
		kgo.RecordDeliveryTimeout(c.ProduceTimeout),
		kgo.WithHooks(tel.Hooks()...),
	}
	if c.ClientID != "" {
		opts = append(opts, kgo.ClientID(c.ClientID))
	}
	if c.TLS != nil {
		opts = append(opts, kgo.DialTLSConfig(c.TLS))
	}
	if c.SASL != nil {
		opts = append(opts, kgo.SASL(c.SASL))
	}
	return opts
}

// New creates a Kafka client from cfg and verifies connectivity. opts are
// appended after the defaults, letting the caller override or extend them.
func New(ctx context.Context, cfg Config, opts ...kgo.Opt) (*kgo.Client, error) {
	cfg = cfg.applyDefaults()
	return newClient(ctx, append(cfg.options(), opts...))
}

func newClient(ctx context.Context, opts []kgo.Opt) (*kgo.Client, error) {
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("kafka: create client: %w", err)
	}
	if err := client.Ping(ctx); err != nil {
		client.Close()
		return nil, fmt.Errorf("kafka: ping: %w", err)
	}
	return client, nil
}

// Closer adapts client.Close to the shutdown hook signature used by
// grpc.RunnerConfig.OnShutdown. It uses CloseAllowingRebalance, which is
// required for consumers created with NewConsumer (rebalances are blocked
// while polling) and equivalent to Close for producers. Buffered records not
// yet delivered are failed, which is safe when producing through the outbox.
func Closer(client *kgo.Client) func(context.Context) error {
	return func(context.Context) error {
		client.CloseAllowingRebalance()
		return nil
	}
}

// isShutdown reports whether err means the client or context is going away.
func isShutdown(err error) bool {
	return errors.Is(err, kgo.ErrClientClosed) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}
