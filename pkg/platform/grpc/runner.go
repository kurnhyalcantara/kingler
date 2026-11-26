package grpc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"
	grpclib "google.golang.org/grpc"
)

// RunnerConfig configures the service runner. It owns the listeners and the
// shutdown sequence; the composition root still registers its own services on
// GRPCServer (via generated RegisterXxxServer calls) before invoking Run.
type RunnerConfig struct {
	// GRPCServer is the server to serve, typically from NewServer. Required.
	GRPCServer *grpclib.Server
	// GRPCAddr is the listen address for gRPC, e.g. ":50051". Required.
	GRPCAddr string
	// GatewayHandler, when non-nil, is served over HTTP on HTTPAddr,
	// typically the ServeMux from NewGatewayMux.
	GatewayHandler http.Handler
	// HTTPAddr is the listen address for the gateway, e.g. ":8080".
	// Required when GatewayHandler is set.
	HTTPAddr string
	// ShutdownTimeout bounds graceful shutdown. Defaults to 15s.
	ShutdownTimeout time.Duration
	// Workers are long-running background tasks (e.g. outbox.Relay.Run, a
	// Kafka consume loop) started alongside the servers. Each receives a
	// context that is cancelled on shutdown and must return promptly then; a
	// worker returning a non-nil error triggers shutdown of everything else.
	// Returning nil before shutdown simply ends that worker.
	Workers []func(context.Context) error
	// OnShutdown runs after the servers and workers stop, for closing resources such as
	// Clients, telemetry, or database pools. Errors are joined and returned
	// by Run. Hooks run in the given order.
	OnShutdown []func(context.Context) error
	// Logger records lifecycle messages. Defaults to slog.Default().
	Logger *slog.Logger
}

// applyDefaults fills unset fields with sensible defaults.
func (c RunnerConfig) applyDefaults() RunnerConfig {
	if c.ShutdownTimeout == 0 {
		c.ShutdownTimeout = 15 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// Run starts the gRPC server and, if configured, the grpc-gateway HTTP server,
// blocking until ctx is cancelled, an OS signal (SIGINT/SIGTERM) arrives, or a
// server fails. It then performs an ordered graceful shutdown (gRPC
// GracefulStop, HTTP Shutdown) and runs the OnShutdown hooks, returning any
// joined errors.
func Run(ctx context.Context, cfg RunnerConfig) error {
	cfg = cfg.applyDefaults()

	if cfg.GRPCServer == nil {
		return errors.New("grpc: runner GRPCServer is required")
	}
	if cfg.GRPCAddr == "" {
		return errors.New("grpc: runner GRPCAddr is required")
	}
	if cfg.GatewayHandler != nil && cfg.HTTPAddr == "" {
		return errors.New("grpc: runner HTTPAddr is required when GatewayHandler is set")
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	grpcLis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("grpc: listen %s: %w", cfg.GRPCAddr, err)
	}

	var httpSrv *http.Server
	if cfg.GatewayHandler != nil {
		httpSrv = &http.Server{Addr: cfg.HTTPAddr, Handler: cfg.GatewayHandler}
	}

	g, gctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		cfg.Logger.Info("grpc server listening", "addr", grpcLis.Addr().String())
		if err := cfg.GRPCServer.Serve(grpcLis); err != nil && !errors.Is(err, grpclib.ErrServerStopped) {
			return fmt.Errorf("grpc: serve: %w", err)
		}
		return nil
	})

	if httpSrv != nil {
		g.Go(func() error {
			cfg.Logger.Info("gateway listening", "addr", cfg.HTTPAddr)
			if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				return fmt.Errorf("grpc: gateway serve: %w", err)
			}
			return nil
		})
	}

	for i, worker := range cfg.Workers {
		g.Go(func() error {
			if err := worker(gctx); err != nil && !errors.Is(err, context.Canceled) {
				return fmt.Errorf("grpc: worker %d: %w", i, err)
			}
			return nil
		})
	}

	// Watch for cancellation (signal, parent ctx, or a failing server) and stop
	// the servers gracefully.
	g.Go(func() error {
		<-gctx.Done()
		cfg.Logger.Info("shutting down")

		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()

		cfg.GRPCServer.GracefulStop()
		if httpSrv != nil {
			if err := httpSrv.Shutdown(shutdownCtx); err != nil {
				return fmt.Errorf("grpc: gateway shutdown: %w", err)
			}
		}
		return nil
	})

	waitErr := g.Wait()

	// Cleanup runs regardless of how we exited. A clean signal-driven shutdown
	// surfaces as context.Canceled, which is not a real error.
	var errs []error
	if waitErr != nil && !errors.Is(waitErr, context.Canceled) {
		errs = append(errs, waitErr)
	}

	cleanupCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	for _, fn := range cfg.OnShutdown {
		if err := fn(cleanupCtx); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}
