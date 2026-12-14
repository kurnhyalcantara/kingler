package apperror

import (
	"errors"
	"testing"
)

func TestWithBizReturnsCopy(t *testing.T) {
	base := Unauthenticated("invalid credentials")
	tagged := base.WithBiz("ERR-LOGIN-001", "BACK")

	if base.BizCode != "" || base.ClientCode != "" {
		t.Fatalf("receiver was modified: %+v", base)
	}
	if tagged.BizCode != "ERR-LOGIN-001" || tagged.ClientCode != "BACK" {
		t.Fatalf("unexpected tagged error: %+v", tagged)
	}
	if tagged.Code != CodeUnauthenticated || tagged.Message != "invalid credentials" {
		t.Fatalf("category and message must be preserved: %+v", tagged)
	}
}

func TestWithDataReturnsCopyAndKeepsBiz(t *testing.T) {
	base := New(CodePermissionDenied, "locked").WithBiz("ERR-LOGIN-003", "BACK")
	withData := base.WithData(map[string]string{"lockout_type": "TEMPORARY"})

	if base.Data != nil {
		t.Fatalf("receiver was modified: %+v", base)
	}
	if withData.BizCode != "ERR-LOGIN-003" || withData.Data["lockout_type"] != "TEMPORARY" {
		t.Fatalf("unexpected error: %+v", withData)
	}
}

func TestWrapKeepsCauseThroughWithBiz(t *testing.T) {
	cause := errors.New("db down")
	err := Internal(cause).WithBiz("ERR-SYSTEM-001", "BACK")

	if !errors.Is(err, cause) {
		t.Fatal("cause must survive WithBiz")
	}
}
