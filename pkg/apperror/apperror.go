// Package apperror defines transport-agnostic application errors.
// Usecases and repositories return *Error values; the delivery layer
// (via the error-mapping interceptor and the gateway error handler)
// translates them to gRPC and HTTP responses. This package must stay free
// of transport imports.
package apperror

import "fmt"

type Code string

const (
	CodeInvalidArgument  Code = "INVALID_ARGUMENT"
	CodeUnauthenticated  Code = "UNAUTHENTICATED"
	CodePermissionDenied Code = "PERMISSION_DENIED"
	CodeNotFound         Code = "NOT_FOUND"
	CodeConflict         Code = "CONFLICT"
	CodeInternal         Code = "INTERNAL"
)

// Error is an application error. Code is the coarse category that selects
// the gRPC/HTTP status class. BizCode, ClientCode and Data are optional and
// carry the business-level error contract: a stable machine code (e.g.
// "ERR-LOGIN-001"), the code shown to the client app, and extra
// client-visible fields. Human-readable title/description for a BizCode are
// resolved at the edge from an errcatalog.Catalog, never stored here.
type Error struct {
	Code       Code
	Message    string
	BizCode    string
	ClientCode string
	Data       map[string]string
	cause      error
}

func (e *Error) Error() string {
	if e.cause != nil {
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.cause)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func (e *Error) Unwrap() error { return e.cause }

// WithBiz returns a copy of e tagged with a business code and the code the
// client app should see. The receiver is not modified, so shared error
// values are safe to tag per call site.
func (e *Error) WithBiz(bizCode, clientCode string) *Error {
	c := *e
	c.BizCode, c.ClientCode = bizCode, clientCode
	return &c
}

// WithData returns a copy of e carrying extra client-visible fields (for
// example lockout_type), rendered under "data" in the error body. Keys
// "code_client" and "feature" are reserved and ignored when rendering.
func (e *Error) WithData(data map[string]string) *Error {
	c := *e
	c.Data = data
	return &c
}

func New(code Code, message string) *Error {
	return &Error{Code: code, Message: message}
}

func Newf(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Wrap attaches a cause that is preserved for logs/errors.Is but never
// exposed to clients (only Code and Message cross the transport boundary).
func Wrap(err error, code Code, message string) *Error {
	return &Error{Code: code, Message: message, cause: err}
}

func Invalid(message string) *Error         { return New(CodeInvalidArgument, message) }
func Unauthenticated(message string) *Error { return New(CodeUnauthenticated, message) }
func NotFound(message string) *Error        { return New(CodeNotFound, message) }
func Conflict(message string) *Error        { return New(CodeConflict, message) }
func Internal(err error) *Error             { return Wrap(err, CodeInternal, "internal error") }
