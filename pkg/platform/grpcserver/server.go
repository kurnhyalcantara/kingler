// Package grpcserver membuat server gRPC untuk RPC internal dan streaming.
package grpcserver

import (
	"cmp"
	"log/slog"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

type Config struct {
	MaxConnectionAge      time.Duration
	MaxConnectionAgeGrace time.Duration
	KeepaliveTime         time.Duration
	KeepaliveTimeout      time.Duration
	MaxStreamsPerCaller   int
}

func (c *Config) applyDefaults() {
	c.MaxConnectionAge = cmp.Or(c.MaxConnectionAge, 30*time.Minute)
	c.MaxConnectionAgeGrace = cmp.Or(c.MaxConnectionAgeGrace, 30*time.Second)
	c.KeepaliveTime = cmp.Or(c.KeepaliveTime, 30*time.Second)
	c.KeepaliveTimeout = cmp.Or(c.KeepaliveTimeout, 10*time.Second)
	c.MaxStreamsPerCaller = cmp.Or(c.MaxStreamsPerCaller, 100)
}

func New(cfg Config, log *slog.Logger) (server *grpc.Server, err error) {
	cfg.applyDefaults()
	metrics, err := newStreamMetrics()
	if err != nil {
		return
	}
	limiter := &streamLimiter{max: cfg.MaxStreamsPerCaller, active: map[string]int{}}

	server = grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionAge:      cfg.MaxConnectionAge,
			MaxConnectionAgeGrace: cfg.MaxConnectionAgeGrace,
			Time:                  cfg.KeepaliveTime,
			Timeout:               cfg.KeepaliveTimeout,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             10 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.ChainUnaryInterceptor(unaryAppError(log), unaryRecover, unaryUser),
		grpc.ChainStreamInterceptor(metrics.intercept, streamAppError(log), limiter.intercept, streamRecover, streamUser),
	)
	return
}
