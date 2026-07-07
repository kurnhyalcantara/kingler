package service

import "testing"

func TestLookup(t *testing.T) {
	e, ok := Lookup(Auth)
	if !ok {
		t.Fatal("expected auth to be registered")
	}
	if e.GRPCPort != 50051 || e.HTTPPort != 8081 {
		t.Fatalf("unexpected auth endpoint: %+v", e)
	}
	if _, ok := Lookup("missing"); ok {
		t.Fatal("expected missing service to be absent")
	}
}

func TestTargetsAndAddrs(t *testing.T) {
	e := Registry[Auth]

	if got := e.GRPCTarget("localhost"); got != "localhost:50051" {
		t.Fatalf("GRPCTarget = %q, want localhost:50051", got)
	}
	if got := e.HTTPTarget("localhost"); got != "localhost:8081" {
		t.Fatalf("HTTPTarget = %q, want localhost:8081", got)
	}
	if got := e.GRPCListenAddr(); got != ":50051" {
		t.Fatalf("GRPCListenAddr = %q, want :50051", got)
	}
	if got := e.HTTPListenAddr(); got != ":8081" {
		t.Fatalf("HTTPListenAddr = %q, want :8081", got)
	}
}

func TestNoGateway(t *testing.T) {
	e := Endpoint{Name: "worker", GRPCPort: 50060}

	if got := e.HTTPTarget("localhost"); got != "" {
		t.Fatalf("HTTPTarget = %q, want empty for gateway-less service", got)
	}
	if got := e.HTTPListenAddr(); got != "" {
		t.Fatalf("HTTPListenAddr = %q, want empty for gateway-less service", got)
	}
}
