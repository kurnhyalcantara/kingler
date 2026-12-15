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
// At least one of GRPCServer and HTTPHandler is required.
type RunnerConfig struct {
	// GRPCServer, when non-nil, is served on GRPCAddr, typically from
	// NewServer. Leave it nil when the service exposes no gRPC (no internal
	// or streaming RPC has shipped).
	GRPCServer *grpclib.Server
	// GRPCAddr is the listen address for gRPC, e.g. ":50051". Required when
	// GRPCServer is set.
	GRPCAddr string
	// HTTPHandler, when non-nil, is served over HTTP on HTTPAddr, typically
	// the router from httpapi.NewRouter.
	HTTPHandler http.Handler
	// GatewayHandler is the former name of HTTPHandler.
	//
	// Deprecated: use HTTPHandler.
	GatewayHandler http.Handler
	// HTTPAddr is the listen address for HTTP, e.g. ":8080". Required when
	// HTTPHandler is set.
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
	if c.HTTPHandler == nil {
		c.HTTPHandler = c.GatewayHandler
	}
	return c
}

// Run starts the configured servers (gRPC and/or HTTP) and workers, blocking
// until ctx is cancelled, an OS signal (SIGINT/SIGTERM) arrives, or a server
// fails. It then performs an ordered graceful shutdown (gRPC GracefulStop,
// HTTP Shutdown) and runs the OnShutdown hooks, returning any joined errors.
func Run(ctx context.Context, cfg RunnerConfig) error {
	cfg = cfg.applyDefaults()

	if cfg.GRPCServer == nil && cfg.HTTPHandler == nil {
		return errors.New("grpc: runner needs a GRPCServer or an HTTPHandler")
	}
	if cfg.GRPCServer != nil && cfg.GRPCAddr == "" {
		return errors.New("grpc: runner GRPCAddr is required when GRPCServer is set")
	}
	if cfg.HTTPHandler != nil && cfg.HTTPAddr == "" {
		return errors.New("grpc: runner HTTPAddr is required when HTTPHandler is set")
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	var grpcLis net.Listener
	if cfg.GRPCServer != nil {
		var err error
		if grpcLis, err = net.Listen("tcp", cfg.GRPCAddr); err != nil {
			return fmt.Errorf("grpc: listen %s: %w", cfg.GRPCAddr, err)
		}
	}

	var httpSrv *http.Server
	if cfg.HTTPHandler != nil {
		httpSrv = &http.Server{Addr: cfg.HTTPAddr, Handler: cfg.HTTPHandler, ReadHeaderTimeout: 10 * time.Second}
	}

	g, gctx := errgroup.WithContext(ctx)

	if cfg.GRPCServer != nil {
		g.Go(func() error {
			cfg.Logger.Info("grpc server listening", "addr", grpcLis.Addr().String())
			if err := cfg.GRPCServer.Serve(grpcLis); err != nil && !errors.Is(err, grpclib.ErrServerStopped) {
				return fmt.Errorf("grpc: serve: %w", err)
			}
			return nil
		})
	}

	if httpSrv != nil {
		g.Go(func() error {
			cfg.Logger.Info("http server listening", "addr", cfg.HTTPAddr)
			if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				return fmt.Errorf("grpc: http serve: %w", err)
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

		if cfg.GRPCServer != nil {
			cfg.GRPCServer.GracefulStop()
		}
		if httpSrv != nil {
			if err := httpSrv.Shutdown(shutdownCtx); err != nil {
				return fmt.Errorf("grpc: http shutdown: %w", err)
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
