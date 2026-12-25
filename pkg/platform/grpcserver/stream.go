package grpcserver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
)

var errTooManyStreams = apperror.New(apperror.KindRateLimited, apperror.CodeSystem, apperror.ClientCodeSystem)

type (
	streamLimiter struct {
		max    int
		mu     sync.Mutex
		active map[string]int
	}

	streamMetrics struct {
		duration metric.Float64Histogram
		messages metric.Int64Counter
	}

	countingStream struct {
		grpc.ServerStream
		sent     atomic.Int64
		received atomic.Int64
	}
)

// intercept membatasi per alamat IP, karena MaxConcurrentStreams gRPC hanya berlaku per koneksi
// dan ikut menghitung RPC unary.
func (l *streamLimiter) intercept(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	caller := callerHost(ss.Context())
	if !l.acquire(caller) {
		return errTooManyStreams.WithCause(fmt.Errorf("caller %s reached %d concurrent streams", caller, l.max))
	}
	defer l.release(caller)
	return handler(srv, ss)
}

func (l *streamLimiter) acquire(caller string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.active[caller] >= l.max {
		return false
	}
	l.active[caller]++
	return true
}

func (l *streamLimiter) release(caller string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.active[caller]--
	if l.active[caller] == 0 {
		delete(l.active, caller)
	}
}

func callerHost(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok || p.Addr == nil {
		return "unknown"
	}
	host, _, err := net.SplitHostPort(p.Addr.String())
	if err != nil {
		return p.Addr.String()
	}
	return host
}

func newStreamMetrics() (m *streamMetrics, err error) {
	meter := otel.Meter("github.com/kurnhyalcantara/kingler/pkg/platform/grpcserver")
	duration, durationErr := meter.Float64Histogram("grpc.server.stream.duration", metric.WithUnit("s"))
	messages, messagesErr := meter.Int64Counter("grpc.server.stream.messages", metric.WithUnit("{message}"))
	err = errors.Join(durationErr, messagesErr)
	if err != nil {
		err = fmt.Errorf("grpcserver: %w", err)
		return
	}
	m = &streamMetrics{duration: duration, messages: messages}
	return
}

func (m *streamMetrics) intercept(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	start := time.Now()
	counting := &countingStream{ServerStream: ss}
	err := handler(srv, counting)

	ctx := context.WithoutCancel(ss.Context())
	method := attribute.String("rpc.method", info.FullMethod)
	m.duration.Record(ctx, time.Since(start).Seconds(),
		metric.WithAttributes(method, attribute.String("close_reason", status.Code(err).String())))
	m.messages.Add(ctx, counting.sent.Load(), metric.WithAttributes(method, attribute.String("direction", "sent")))
	m.messages.Add(ctx, counting.received.Load(), metric.WithAttributes(method, attribute.String("direction", "received")))
	return err
}

func (s *countingStream) SendMsg(msg any) error {
	err := s.ServerStream.SendMsg(msg)
	if err == nil {
		s.sent.Add(1)
	}
	return err
}

func (s *countingStream) RecvMsg(msg any) error {
	err := s.ServerStream.RecvMsg(msg)
	if err == nil {
		s.received.Add(1)
	}
	return err
}
