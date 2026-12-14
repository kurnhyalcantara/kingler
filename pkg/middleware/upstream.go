package middleware

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
)

// UpstreamError converts an error returned by a call to another service into
// an *apperror.Error, so outbound adapters handle every upstream failure the
// same way:
//
//   - A business error (a status carrying the ErrorInfo attached by the
//     upstream's AppError interceptor) keeps its business code, client code
//     and extra data, and its category follows the gRPC code. Returned as is,
//     the code reaches this service's own clients; the caller may instead
//     inspect BizCode and return a code of its own.
//   - Anything else (Unavailable, DeadlineExceeded, an upstream panic, a
//     status without ErrorInfo) becomes apperror.Internal with err as the
//     cause, rendered as a system error.
//
// The upstream feature is dropped: this service's AppError sets its own when
// the error is returned. nil stays nil, and an *apperror.Error is returned
// unchanged.
func UpstreamError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*apperror.Error](err); ok {
		return err
	}

	st, isStatus := status.FromError(err)
	if !isStatus {
		return apperror.Internal(err)
	}
	code, clientCode, meta, ok := businessError(st)
	if !ok {
		return apperror.Internal(err)
	}

	appErr := apperror.New(categoryOf(st.Code()), st.Message()).WithBiz(code, clientCode)
	data := make(map[string]string, len(meta))
	for k, v := range meta {
		if k != MetaClientCode && k != MetaFeature {
			data[k] = v
		}
	}
	if len(data) > 0 {
		appErr = appErr.WithData(data)
	}
	return appErr
}

// ClientAppError is a unary client interceptor that passes every error of an
// outbound call through UpstreamError. Install it on connections to other
// services, never on the gateway's loopback connection (the gateway needs the
// raw status):
//
//	kgrpc.NewClient(kgrpc.ClientConfig{
//	    Target:      cfg.AuthTarget,
//	    DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(middleware.ClientAppError())},
//	})
func ClientAppError() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return UpstreamError(invoker(ctx, method, req, reply, cc, opts...))
	}
}

// categoryOf is the inverse of grpcCode.
func categoryOf(code codes.Code) apperror.Code {
	switch code {
	case codes.InvalidArgument:
		return apperror.CodeInvalidArgument
	case codes.Unauthenticated:
		return apperror.CodeUnauthenticated
	case codes.PermissionDenied:
		return apperror.CodePermissionDenied
	case codes.NotFound:
		return apperror.CodeNotFound
	case codes.AlreadyExists:
		return apperror.CodeConflict
	default:
		return apperror.CodeInternal
	}
}
