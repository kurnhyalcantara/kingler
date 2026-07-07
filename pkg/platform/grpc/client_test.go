package grpc

import (
	"crypto/tls"
	"testing"
)

func TestNewClientRequiresTarget(t *testing.T) {
	if _, err := NewClient(ClientConfig{}); err == nil {
		t.Fatal("expected error for empty target")
	}
}

func TestNewClientInsecureAndTLS(t *testing.T) {
	conn, err := NewClient(ClientConfig{Target: "localhost:50051"})
	if err != nil {
		t.Fatalf("insecure: %v", err)
	}
	_ = conn.Close()

	conn, err = NewClient(ClientConfig{Target: "localhost:50051", TLS: &tls.Config{}})
	if err != nil {
		t.Fatalf("tls: %v", err)
	}
	_ = conn.Close()
}

func TestClientsRegistry(t *testing.T) {
	clients, err := NewClients(ClientsConfig{
		"users":  {Target: "localhost:50051"},
		"orders": {Target: "localhost:50052"},
	})
	if err != nil {
		t.Fatalf("new clients: %v", err)
	}
	if clients.Get("users") == nil {
		t.Fatal("expected users connection")
	}
	if clients.Get("missing") != nil {
		t.Fatal("expected nil for a service that was not configured")
	}
	if err := clients.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestNewClientsFailsOnBadTarget(t *testing.T) {
	if _, err := NewClients(ClientsConfig{"bad": {Target: ""}}); err == nil {
		t.Fatal("expected error for empty target")
	}
}
