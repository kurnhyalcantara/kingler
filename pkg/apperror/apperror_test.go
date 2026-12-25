package apperror

import (
	"errors"
	"fmt"
	"io"
	"testing"
)

var errNotFound = New(KindNotFound, "ERR-X-001", "03")

func TestFrom(t *testing.T) {
	wrapped := fmt.Errorf("repo: %w", errNotFound)
	if got := From(wrapped); got != errNotFound {
		t.Errorf("From(wrapped) = %v, want the original error", got)
	}

	got := From(io.EOF)
	if got.Code != CodeSystem || got.Kind != KindInternal {
		t.Errorf("From(io.EOF) = %+v, want a system error", got)
	}
	if !errors.Is(got, io.EOF) {
		t.Error("system error lost its cause")
	}
}

func TestCopiesDoNotChangeTheOriginal(t *testing.T) {
	data := map[string]string{"k": "v"}
	e := errNotFound.WithData(data).WithCause(io.EOF)
	data["k"] = "changed"

	if e.Data["k"] != "v" {
		t.Error("Data shares the caller's map")
	}
	if errNotFound.Data != nil || errNotFound.Unwrap() != nil {
		t.Error("the package-level error was modified")
	}
	if !errors.Is(e, errNotFound) || !errors.Is(e, io.EOF) {
		t.Error("the copy must match both its code and its cause")
	}
	if errors.Is(e, New(KindNotFound, "ERR-X-002", "03")) {
		t.Error("errors with different codes must not match")
	}
}
