package grpc

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	grpclib "google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// freeAddr reserves an ephemeral loopback port and returns its address. The
// listener is closed so the runner can bind it; the small reuse window is
// acceptable for a test.
func freeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := lis.Addr().String()
	if err := lis.Close(); err != nil {
		t.Fatalf("close reserved listener: %v", err)
	}
	return addr
}

func TestRunServesAndShutsDown(t *testing.T) {
	srv, _ := NewServer()
	addr := freeAddr(t)

	var cleaned atomic.Bool
	ctx, cancel := context.WithCancel(context.Background())

	runErr := make(chan error, 1)
	go func() {
		runErr <- Run(ctx, RunnerConfig{
			GRPCServer: srv,
			GRPCAddr:   addr,
			OnShutdown: []func(context.Context) error{
				func(context.Context) error { cleaned.Store(true); return nil },
			},
		})
	}()

	conn, err := NewClient(ClientConfig{Target: addr})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	checkCtx, checkCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer checkCancel()
	resp, err := healthpb.NewHealthClient(conn).Check(
		checkCtx, &healthpb.HealthCheckRequest{}, grpclib.WaitForReady(true),
	)
	if err != nil {
		t.Fatalf("health check: %v", err)
	}
	if resp.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("status = %v, want SERVING", resp.Status)
	}

	cancel()
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after context cancel")
	}
	if !cleaned.Load() {
		t.Fatal("OnShutdown hook did not run")
	}
}

func TestRunRequiresServer(t *testing.T) {
	if err := Run(context.Background(), RunnerConfig{GRPCAddr: ":0"}); err == nil {
		t.Fatal("expected error when GRPCServer is nil")
	}
}

func TestRunRequiresGatewayAddr(t *testing.T) {
	srv, _ := NewServer()
	err := Run(context.Background(), RunnerConfig{
		GRPCServer:     srv,
		GRPCAddr:       "127.0.0.1:0",
		GatewayHandler: http.NewServeMux(),
	})
	if err == nil {
		t.Fatal("expected error when GatewayHandler is set without HTTPAddr")
	}
}

func TestRunWorkersStopOnCancel(t *testing.T) {
	srv, _ := NewServer()
	started := make(chan struct{})
	var stopped atomic.Bool

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() {
		runErr <- Run(ctx, RunnerConfig{
			GRPCServer: srv,
			GRPCAddr:   freeAddr(t),
			Workers: []func(context.Context) error{
				func(ctx context.Context) error {
					close(started)
					<-ctx.Done()
					stopped.Store(true)
					return ctx.Err() // context.Canceled is not reported
				},
			},
		})
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not start")
	}
	cancel()
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after context cancel")
	}
	if !stopped.Load() {
		t.Fatal("worker did not observe cancellation")
	}
}

func TestRunWorkerErrorShutsDown(t *testing.T) {
	srv, _ := NewServer()
	boom := errors.New("boom")

	runErr := make(chan error, 1)
	go func() {
		runErr <- Run(context.Background(), RunnerConfig{
			GRPCServer: srv,
			GRPCAddr:   freeAddr(t),
			Workers: []func(context.Context) error{
				func(context.Context) error { return boom },
			},
		})
	}()

	select {
	case err := <-runErr:
		if !errors.Is(err, boom) {
			t.Fatalf("Run error = %v, want %v", err, boom)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after worker failure")
	}
}
