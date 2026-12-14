package middleware

import (
	"context"
	"errors"
	"maps"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
)

const (
	// ErrorDomain is the ErrorInfo.Domain set on business errors.
	ErrorDomain = "kingler.apperror"
	// MetaClientCode and MetaFeature are reserved ErrorInfo.Metadata keys:
	// the code shown to the client app, and the gRPC full method name used
	// to scope catalog lookups.
	MetaClientCode = "code_client"
	MetaFeature    = "feature"
)

// AppError translates *apperror.Error values returned by handlers/usecases
// into gRPC status errors. Errors that carry a BizCode additionally attach
// an errdetails.ErrorInfo (Reason = BizCode) so the gateway error handler
// and gRPC callers can read the business code. Unknown error types become
// Internal with a generic message so internals never leak to clients.
func AppError() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, err := handler(ctx, req)
		if err == nil {
			return resp, nil
		}

		appErr, ok := errors.AsType[*apperror.Error](err)
		if !ok {
			if _, isStatus := status.FromError(err); isStatus {
				return nil, err
			}
			return nil, status.Error(codes.Internal, "internal error")
		}

		st := status.New(grpcCode(appErr.Code), appErr.Message)
		if appErr.BizCode != "" {
			meta := make(map[string]string, len(appErr.Data)+2)
			maps.Copy(meta, appErr.Data)
			meta[MetaClientCode] = appErr.ClientCode
			meta[MetaFeature] = info.FullMethod
			if withInfo, derr := st.WithDetails(&errdetails.ErrorInfo{
				Reason:   appErr.BizCode,
				Domain:   ErrorDomain,
				Metadata: meta,
			}); derr == nil {
				st = withInfo
			}
		}
		return nil, st.Err()
	}
}

func grpcCode(code apperror.Code) codes.Code {
	switch code {
	case apperror.CodeInvalidArgument:
		return codes.InvalidArgument
	case apperror.CodeUnauthenticated:
		return codes.Unauthenticated
	case apperror.CodePermissionDenied:
		return codes.PermissionDenied
	case apperror.CodeNotFound:
		return codes.NotFound
	case apperror.CodeConflict:
		return codes.AlreadyExists
	default:
		return codes.Internal
	}
}
