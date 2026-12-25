// Package apperror adalah model error berkode bisnis yang dipakai semua transport.
package apperror

import (
	"errors"
	"maps"
)

const (
	CodeSuccess       = "00"
	ClientCodeSuccess = "00"
	CodeSystem        = "ERR-SYSTEM-001"
	ClientCodeSystem  = "99"

	CodeRequestBody   = "ERR-REQUEST-001"
	CodeRequestField  = "ERR-REQUEST-003"
	ClientCodeRequest = "02"
)

const (
	KindInternal Kind = iota
	KindInvalid
	KindUnauthenticated
	KindPermissionDenied
	KindNotFound
	KindAlreadyExists
	KindRateLimited
)

type (
	Kind uint8

	Error struct {
		Code       string
		ClientCode string
		Kind       Kind
		Data       map[string]string
		cause      error
	}
)

func New(kind Kind, code, clientCode string) *Error {
	return &Error{Kind: kind, Code: code, ClientCode: clientCode}
}

func System(cause error) *Error {
	return &Error{Kind: KindInternal, Code: CodeSystem, ClientCode: ClientCodeSystem, cause: cause}
}

// From mengubah error tanpa kode bisnis menjadi ERR-SYSTEM-001.
func From(err error) *Error {
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	return System(err)
}

// WithData mengembalikan salinan, sehingga aman dipakai pada error level package.
func (e *Error) WithData(data map[string]string) *Error {
	c := *e
	c.Data = maps.Clone(data)
	return &c
}

// WithCause mengembalikan salinan, sehingga aman dipakai pada error level package.
func (e *Error) WithCause(cause error) *Error {
	c := *e
	c.cause = cause
	return &c
}

func (e *Error) Error() string {
	if e.cause == nil {
		return e.Code
	}
	return e.Code + ": " + e.cause.Error()
}

func (e *Error) Unwrap() error { return e.cause }

// Is membandingkan kode, karena WithData dan WithCause menghasilkan salinan.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Code == e.Code
}
