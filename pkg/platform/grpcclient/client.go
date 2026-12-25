// Package grpcclient membuat koneksi gRPC ke service lain di network internal.
package grpcclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
	"github.com/kurnhyalcantara/kingler/pkg/authuser"
)

type appErrorStream struct{ grpc.ClientStream }

func New(target string) (conn *grpc.ClientConn, err error) {
	conn, err = grpc.NewClient(target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
		grpc.WithChainUnaryInterceptor(unaryClientAppError, unaryUser),
		grpc.WithChainStreamInterceptor(streamClientAppError, streamUser),
	)
	if err != nil {
		err = fmt.Errorf("grpcclient: %s: %w", target, err)
	}
	return
}

func unaryClientAppError(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
	invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	return fromStatus(invoker(ctx, method, req, reply, cc, opts...))
}

func streamClientAppError(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
	streamer grpc.Streamer, opts ...grpc.CallOption) (stream grpc.ClientStream, err error) {
	opened, err := streamer(ctx, desc, cc, method, opts...)
	if err != nil {
		err = fromStatus(err)
		return
	}
	stream = &appErrorStream{opened}
	return
}

func (s *appErrorStream) SendMsg(msg any) error { return fromStatus(s.ClientStream.SendMsg(msg)) }
func (s *appErrorStream) RecvMsg(msg any) error { return fromStatus(s.ClientStream.RecvMsg(msg)) }
func (s *appErrorStream) CloseSend() error      { return fromStatus(s.ClientStream.CloseSend()) }

func (s *appErrorStream) Header() (md metadata.MD, err error) {
	md, err = s.ClientStream.Header()
	err = fromStatus(err)
	return
}

// fromStatus mempertahankan io.EOF, karena itu penanda akhir stream, bukan error.
func fromStatus(err error) error {
	if err == nil || errors.Is(err, io.EOF) {
		return err
	}
	st, ok := status.FromError(err)
	if !ok {
		return apperror.System(err)
	}
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok || info.GetReason() == "" || info.GetReason() == apperror.CodeSystem {
			continue
		}
		data := map[string]string{}
		for key, value := range info.GetMetadata() {
			if key != "code_client" && key != "feature" {
				data[key] = value
			}
		}
		e := apperror.New(kind(st.Code()), info.GetReason(), info.GetMetadata()["code_client"]).WithCause(err)
		if len(data) > 0 {
			e = e.WithData(data)
		}
		return e
	}
	return apperror.System(err)
}

func kind(code codes.Code) apperror.Kind {
	switch code {
	case codes.InvalidArgument:
		return apperror.KindInvalid
	case codes.Unauthenticated:
		return apperror.KindUnauthenticated
	case codes.PermissionDenied:
		return apperror.KindPermissionDenied
	case codes.NotFound:
		return apperror.KindNotFound
	case codes.AlreadyExists:
		return apperror.KindAlreadyExists
	case codes.ResourceExhausted:
		return apperror.KindRateLimited
	default:
		return apperror.KindInternal
	}
}

func unaryUser(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
	invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	return invoker(withUser(ctx), method, req, reply, cc, opts...)
}

func streamUser(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
	streamer grpc.Streamer, opts ...grpc.CallOption) (stream grpc.ClientStream, err error) {
	return streamer(withUser(ctx), desc, cc, method, opts...)
}

func withUser(ctx context.Context) context.Context {
	user, ok := authuser.FromContext(ctx)
	if !ok {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, authuser.MetadataKey, user.Raw())
}
