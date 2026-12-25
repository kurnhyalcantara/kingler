package grpcclient

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
	"github.com/kurnhyalcantara/kingler/pkg/authuser"
	"github.com/kurnhyalcantara/kingler/pkg/platform/grpcserver"
)

type fakeService struct {
	healthpb.UnimplementedHealthServer
	check func(ctx context.Context) error
	watch func(stream grpc.ServerStreamingServer[healthpb.HealthCheckResponse]) error
}

func (s *fakeService) Check(ctx context.Context, _ *healthpb.HealthCheckRequest) (resp *healthpb.HealthCheckResponse, err error) {
	if s.check == nil {
		return s.UnimplementedHealthServer.Check(ctx, nil)
	}
	return &healthpb.HealthCheckResponse{}, s.check(ctx)
}

func (s *fakeService) Watch(_ *healthpb.HealthCheckRequest, stream grpc.ServerStreamingServer[healthpb.HealthCheckResponse]) error {
	return s.watch(stream)
}

func dial(t *testing.T, cfg grpcserver.Config, service *fakeService, logs io.Writer) healthpb.HealthClient {
	t.Helper()
	server, err := grpcserver.New(cfg, slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	healthpb.RegisterHealthServer(server, service)
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(ln) }()
	t.Cleanup(server.Stop)

	conn, err := New(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return healthpb.NewHealthClient(conn)
}

func TestBusinessErrorSurvivesTheRoundTrip(t *testing.T) {
	kinds := []apperror.Kind{
		apperror.KindInvalid, apperror.KindUnauthenticated, apperror.KindPermissionDenied,
		apperror.KindNotFound, apperror.KindAlreadyExists, apperror.KindRateLimited,
	}
	var want *apperror.Error
	service := &fakeService{
		check: func(context.Context) error { return want },
		watch: func(grpc.ServerStreamingServer[healthpb.HealthCheckResponse]) error { return want },
	}
	client := dial(t, grpcserver.Config{}, service, io.Discard)
	for _, kind := range kinds {
		want = apperror.New(kind, "ERR-IDN-001", "07").
			WithData(map[string]string{"field": "email"}).WithCause(errors.New("internal detail"))

		_, unaryErr := client.Check(t.Context(), &healthpb.HealthCheckRequest{})
		stream, err := client.Watch(t.Context(), &healthpb.HealthCheckRequest{})
		if err != nil {
			t.Fatal(err)
		}
		_, streamErr := stream.Recv()

		for name, err := range map[string]error{"unary": unaryErr, "stream": streamErr} {
			got := apperror.From(err)
			if got.Code != want.Code || got.ClientCode != want.ClientCode || got.Kind != kind {
				t.Errorf("%s kind %d: got %+v", name, kind, got)
			}
			if len(got.Data) != 1 || got.Data["field"] != "email" {
				t.Errorf("%s kind %d: data = %v", name, kind, got.Data)
			}
			if strings.Contains(err.Error(), "internal detail") {
				t.Errorf("%s: the cause leaked to the caller: %v", name, err)
			}
		}
	}
}

func TestSystemErrors(t *testing.T) {
	tests := map[string]struct {
		check func(context.Context) error
		code  codes.Code
	}{
		"plain error":   {func(context.Context) error { return errors.New("db password wrong") }, codes.Internal},
		"panic":         {func(context.Context) error { panic("db password wrong") }, codes.Internal},
		"unimplemented": {nil, codes.Unimplemented},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			var logs bytes.Buffer
			client := dial(t, grpcserver.Config{}, &fakeService{check: tt.check}, &logs)
			_, err := client.Check(t.Context(), &healthpb.HealthCheckRequest{})
			got := apperror.From(err)
			if got.Code != apperror.CodeSystem || status.Code(got.Unwrap()) != tt.code {
				t.Errorf("err = %v, want %s with %s", err, apperror.CodeSystem, tt.code)
			}
			if strings.Contains(err.Error(), "password") {
				t.Errorf("the cause leaked to the caller: %v", err)
			}
			if tt.check != nil && !strings.Contains(logs.String(), "password") {
				t.Error("the cause was not logged")
			}
		})
	}
}

func TestTransportFailureIsASystemError(t *testing.T) {
	conn, err := New("127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_, err = healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{})
	if apperror.From(err).Code != apperror.CodeSystem {
		t.Errorf("err = %v", err)
	}
}

func TestUserContextIsForwardedUnchanged(t *testing.T) {
	raw := `{"identity_id":"identity_1",  "future_field":"x"}`
	var got authuser.User
	var found bool
	read := func(ctx context.Context) error {
		got, found = authuser.FromContext(ctx)
		return nil
	}
	client := dial(t, grpcserver.Config{}, &fakeService{
		check: read,
		watch: func(s grpc.ServerStreamingServer[healthpb.HealthCheckResponse]) error { return read(s.Context()) },
	}, io.Discard)

	user, err := authuser.Parse([]string{raw})
	if err != nil {
		t.Fatal(err)
	}
	ctx := authuser.NewContext(t.Context(), user)
	_, err = client.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil || got.Raw() != raw {
		t.Errorf("unary: raw = %q, err = %v", got.Raw(), err)
	}

	got = authuser.User{}
	stream, err := client.Watch(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = stream.Recv()
	if !errors.Is(err, io.EOF) || got.Raw() != raw {
		t.Errorf("stream: raw = %q, err = %v; want io.EOF", got.Raw(), err)
	}

	_, err = client.Check(t.Context(), &healthpb.HealthCheckRequest{})
	if err != nil || found {
		t.Errorf("without a user: found = %v, err = %v", found, err)
	}

	bad := metadata.AppendToOutgoingContext(t.Context(), authuser.MetadataKey, "{}")
	_, err = client.Check(bad, &healthpb.HealthCheckRequest{})
	if status.Code(apperror.From(err).Unwrap()) != codes.Unauthenticated {
		t.Errorf("invalid user: err = %v, want Unauthenticated", err)
	}
}

func TestStreamLimitPerCaller(t *testing.T) {
	client := dial(t, grpcserver.Config{MaxStreamsPerCaller: 1}, &fakeService{
		check: func(context.Context) error { return nil },
		watch: func(s grpc.ServerStreamingServer[healthpb.HealthCheckResponse]) error {
			err := s.Send(&healthpb.HealthCheckResponse{})
			if err != nil {
				return err
			}
			<-s.Context().Done()
			return nil
		},
	}, io.Discard)

	open := func(ctx context.Context) error {
		stream, err := client.Watch(ctx, &healthpb.HealthCheckRequest{})
		if err != nil {
			return err
		}
		_, err = stream.Recv()
		return err
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	err = open(t.Context())
	if status.Code(apperror.From(err).Unwrap()) != codes.ResourceExhausted {
		t.Fatalf("second stream: err = %v, want ResourceExhausted", err)
	}
	_, err = client.Check(t.Context(), &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Errorf("unary RPCs must not count towards the stream limit: %v", err)
	}

	cancel()
	deadline := time.Now().Add(5 * time.Second)
	for open(t.Context()) != nil {
		if time.Now().After(deadline) {
			t.Fatal("the slot was not released after the first stream closed")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestStreamClosesAtMaxAge(t *testing.T) {
	client := dial(t, grpcserver.Config{
		MaxConnectionAge: 50 * time.Millisecond, MaxConnectionAgeGrace: 50 * time.Millisecond,
	}, &fakeService{watch: func(s grpc.ServerStreamingServer[healthpb.HealthCheckResponse]) error {
		<-s.Context().Done()
		return s.Context().Err()
	}}, io.Discard)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream, err := client.Watch(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = stream.Recv()
	if err == nil || ctx.Err() != nil {
		t.Errorf("err = %v, ctx = %v; want the server to close the stream", err, ctx.Err())
	}
}

func TestStreamMetrics(t *testing.T) {
	reader := metric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(metric.NewMeterProvider(metric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })

	client := dial(t, grpcserver.Config{}, &fakeService{
		watch: func(s grpc.ServerStreamingServer[healthpb.HealthCheckResponse]) error {
			return errors.Join(s.Send(&healthpb.HealthCheckResponse{}), s.Send(&healthpb.HealthCheckResponse{}))
		},
	}, io.Discard)
	stream, err := client.Watch(t.Context(), &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for err == nil {
		_, err = stream.Recv()
	}

	var data metricdata.ResourceMetrics
	err = reader.Collect(t.Context(), &data)
	if err != nil {
		t.Fatal(err)
	}
	sent, reason := int64(0), ""
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "grpc.server.stream.messages":
				for _, p := range m.Data.(metricdata.Sum[int64]).DataPoints {
					direction, _ := p.Attributes.Value("direction")
					if direction.AsString() == "sent" {
						sent = p.Value
					}
				}
			case "grpc.server.stream.duration":
				closeReason, _ := m.Data.(metricdata.Histogram[float64]).DataPoints[0].Attributes.Value("close_reason")
				reason = closeReason.AsString()
			}
		}
	}
	if sent != 2 || reason != "OK" {
		t.Errorf("sent = %d, close_reason = %q; want 2 and OK", sent, reason)
	}
}
