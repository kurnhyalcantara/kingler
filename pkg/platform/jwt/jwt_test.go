package jwt

import (
	"testing"
	"time"
)

func TestSignVerifyRoundTrip(t *testing.T) {
	tm := NewTokenManager(
		WithSecret("test-secret"),
		WithIssuer("kingler-test"),
		WithAccessTTL(time.Minute),
	)

	token, err := tm.SignAccessToken("user-1", "session-1")
	if err != nil {
		t.Fatalf("sign: %v", err)
	}

	claims, err := tm.VerifyAccessToken(token)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if claims.UserID != "user-1" || claims.SessionID != "session-1" {
		t.Fatalf("unexpected claims: %+v", claims)
	}
}

func TestVerifyRejectsForeignSecret(t *testing.T) {
	signer := NewTokenManager(WithSecret("secret-a"), WithIssuer("kingler-test"))
	verifier := NewTokenManager(WithSecret("secret-b"), WithIssuer("kingler-test"))

	token, err := signer.SignAccessToken("user-1", "session-1")
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	if _, err := verifier.VerifyAccessToken(token); err == nil {
		t.Fatal("expected verification to fail for a token signed with a different secret")
	}
}

func TestDefaultTTLs(t *testing.T) {
	tm := NewTokenManager(WithSecret("x"))
	if tm.AccessTTL() != 15*time.Minute {
		t.Fatalf("access ttl default = %v, want 15m", tm.AccessTTL())
	}
	if tm.RefreshTTL() != 720*time.Hour {
		t.Fatalf("refresh ttl default = %v, want 720h", tm.RefreshTTL())
	}
}
