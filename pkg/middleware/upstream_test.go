package middleware

import (
	"context"
	"errors"
	"net"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
)

const upstreamMethod = "/test.v1.Upstream/Call"

// dialUpstream starts a server whose only RPC returns upstreamErr through the
// AppError interceptor, the way another kingler service would, and dials it
// with ClientAppError installed.
func dialUpstream(t *testing.T, upstreamErr error) *grpc.ClientConn {
	t.Helper()
	srv := grpc.NewServer(grpc.ChainUnaryInterceptor(AppError()))
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.v1.Upstream",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Call",
			Handler: func(_ any, ctx context.Context, dec func(any) error, icp grpc.UnaryServerInterceptor) (any, error) {
				in := new(emptypb.Empty)
				if err := dec(in); err != nil {
					return nil, err
				}
				h := func(context.Context, any) (any, error) { return nil, upstreamErr }
				return icp(ctx, in, &grpc.UnaryServerInfo{FullMethod: upstreamMethod}, h)
			},
		}},
	}, struct{}{})

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(ClientAppError()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func call(conn *grpc.ClientConn) error {
	return conn.Invoke(context.Background(), upstreamMethod, &emptypb.Empty{}, &emptypb.Empty{})
}

func TestClientAppErrorKeepsUpstreamBusinessCode(t *testing.T) {
	conn := dialUpstream(t, apperror.Unauthenticated("account locked").
		WithBiz("ERR-LOGIN-003", "03").
		WithData(map[string]string{"lockout_type": "TEMPORARY"}))

	appErr, ok := errors.AsType[*apperror.Error](call(conn))
	if !ok {
		t.Fatal("expected *apperror.Error")
	}
	if appErr.BizCode != "ERR-LOGIN-003" || appErr.ClientCode != "03" || appErr.Code != apperror.CodeUnauthenticated {
		t.Fatalf("unexpected error: %+v", appErr)
	}
	if appErr.Data["lockout_type"] != "TEMPORARY" {
		t.Fatalf("extra data lost: %v", appErr.Data)
	}
	if _, has := appErr.Data[MetaFeature]; has {
		t.Fatalf("upstream feature must be dropped: %v", appErr.Data)
	}
	if _, has := appErr.Data[MetaClientCode]; has {
		t.Fatalf("code_client must not be repeated in data: %v", appErr.Data)
	}
}

func TestClientAppErrorTurnsUncodedUpstreamErrorIntoSystemError(t *testing.T) {
	conn := dialUpstream(t, errors.New("db down")) // upstream AppError hides it as Internal

	appErr, ok := errors.AsType[*apperror.Error](call(conn))
	if !ok || appErr.Code != apperror.CodeInternal || appErr.BizCode != "" {
		t.Fatalf("expected a system error, got %+v", appErr)
	}
}

func TestClientAppErrorTurnsTransportFailureIntoSystemError(t *testing.T) {
	conn, err := grpc.NewClient("127.0.0.1:1",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(ClientAppError()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	got := call(conn)
	appErr, ok := errors.AsType[*apperror.Error](got)
	if !ok || appErr.Code != apperror.CodeInternal || appErr.BizCode != "" {
		t.Fatalf("expected a system error, got %v", got)
	}
	if status.Code(errors.Unwrap(appErr)) != codes.Unavailable {
		t.Fatalf("cause must be kept for logs: %v", errors.Unwrap(appErr))
	}
}

func TestUpstreamErrorIsReScopedByCallerAppError(t *testing.T) {
	conn := dialUpstream(t, apperror.NotFound("x").WithBiz("ERR-SESSION-002", "05"))

	// The caller returns the converted error from its own handler.
	st := status.Convert(run(t, call(conn)))
	var info *errdetails.ErrorInfo
	for _, d := range st.Details() {
		if i, ok := d.(*errdetails.ErrorInfo); ok {
			info = i
		}
	}
	if info == nil || info.GetReason() != "ERR-SESSION-002" || info.GetMetadata()[MetaClientCode] != "05" {
		t.Fatalf("business code not forwarded: %v", st)
	}
	if info.GetMetadata()[MetaFeature] != testMethod {
		t.Fatalf("feature = %q, want the caller's method %q", info.GetMetadata()[MetaFeature], testMethod)
	}
	if st.Code() != codes.NotFound {
		t.Fatalf("category not kept: %v", st.Code())
	}
}

func TestUpstreamErrorNilAndAppErrorPassThrough(t *testing.T) {
	if UpstreamError(nil) != nil {
		t.Fatal("nil must stay nil")
	}
	in := apperror.Conflict("x")
	if UpstreamError(in) != error(in) {
		t.Fatal("*apperror.Error must be returned unchanged")
	}
}
