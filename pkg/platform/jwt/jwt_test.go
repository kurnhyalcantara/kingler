package jwt

import (
	"testing"
	"time"
)

func TestSignVerifyRoundTrip(t *testing.T) {
	tm := NewTokenManager(Config{
		Secret:    "test-secret",
		Issuer:    "kingler-test",
		AccessTTL: time.Minute,
	})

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
	signer := NewTokenManager(Config{Secret: "secret-a", Issuer: "kingler-test"})
	verifier := NewTokenManager(Config{Secret: "secret-b", Issuer: "kingler-test"})

	token, err := signer.SignAccessToken("user-1", "session-1")
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	if _, err := verifier.VerifyAccessToken(token); err == nil {
		t.Fatal("expected verification to fail for a token signed with a different secret")
	}
}

func TestDefaultTTLs(t *testing.T) {
	tm := NewTokenManager(Config{Secret: "x"})
	if tm.AccessTTL() != 15*time.Minute {
		t.Fatalf("access ttl default = %v, want 15m", tm.AccessTTL())
	}
	if tm.RefreshTTL() != 720*time.Hour {
		t.Fatalf("refresh ttl default = %v, want 720h", tm.RefreshTTL())
	}
}
