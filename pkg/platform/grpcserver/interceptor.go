package grpcserver

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"runtime/debug"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
	"github.com/kurnhyalcantara/kingler/pkg/authuser"
)

type contextStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *contextStream) Context() context.Context { return s.ctx }

func unaryAppError(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		resp, err = handler(ctx, req)
		if err != nil {
			resp, err = nil, toStatus(ctx, log, info.FullMethod, err)
		}
		return
	}
}

func streamAppError(log *slog.Logger) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		err := handler(srv, ss)
		if err != nil {
			return toStatus(ss.Context(), log, info.FullMethod, err)
		}
		return nil
	}
}

func toStatus(ctx context.Context, log *slog.Logger, method string, err error) error {
	e := apperror.From(err)
	code := statusCode(ctx, e, err)
	if e.Kind == apperror.KindInternal {
		log.ErrorContext(ctx, "rpc failed", "method", method, "status", code.String(), "error", err)
	}

	md := maps.Clone(e.Data)
	if md == nil {
		md = map[string]string{}
	}
	md["code_client"] = e.ClientCode
	md["feature"] = method
	// Penyebab error hanya ditulis di log, tidak dikirim ke pemanggil.
	st, detailErr := status.New(code, e.Code).WithDetails(&errdetails.ErrorInfo{Reason: e.Code, Metadata: md})
	if detailErr != nil {
		log.ErrorContext(ctx, "attach error info", "method", method, "error", detailErr)
		return status.Error(code, e.Code)
	}
	return st.Err()
}

func statusCode(ctx context.Context, e *apperror.Error, err error) codes.Code {
	switch e.Kind {
	case apperror.KindInvalid:
		return codes.InvalidArgument
	case apperror.KindUnauthenticated:
		return codes.Unauthenticated
	case apperror.KindPermissionDenied:
		return codes.PermissionDenied
	case apperror.KindNotFound:
		return codes.NotFound
	case apperror.KindAlreadyExists:
		return codes.AlreadyExists
	case apperror.KindRateLimited:
		return codes.ResourceExhausted
	}
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Code()
	}
	if status.Code(err) == codes.Unimplemented {
		return codes.Unimplemented
	}
	return codes.Internal
}

func unaryRecover(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	defer recoverTo(&err)
	return handler(ctx, req)
}

func streamRecover(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
	defer recoverTo(&err)
	return handler(srv, ss)
}

func recoverTo(err *error) {
	v := recover()
	if v != nil {
		*err = fmt.Errorf("panic: %v\n%s", v, debug.Stack())
	}
}

func unaryUser(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	ctx, err = withUser(ctx)
	if err != nil {
		return
	}
	return handler(ctx, req)
}

func streamUser(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	ctx, err := withUser(ss.Context())
	if err != nil {
		return err
	}
	return handler(srv, &contextStream{ServerStream: ss, ctx: ctx})
}

// withUser membolehkan RPC tanpa konteks pengguna, mis. dari consumer event.
func withUser(ctx context.Context) (userCtx context.Context, err error) {
	userCtx = ctx
	values := metadata.ValueFromIncomingContext(ctx, authuser.MetadataKey)
	if len(values) == 0 {
		return
	}
	user, err := authuser.Parse(values)
	if err != nil {
		return
	}
	userCtx = authuser.NewContext(ctx, user)
	return
}
