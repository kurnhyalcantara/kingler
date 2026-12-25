package redis

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
)

func TestNewClient(t *testing.T) {
	server := miniredis.RunT(t)
	server.RequireAuth("secret")

	client, err := NewClient(t.Context(), Config{Addr: server.Addr(), Password: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	err = client.Set(t.Context(), "k", "v", 0).Err()
	if err != nil {
		t.Error(err)
	}

	rejected, err := NewClient(t.Context(), Config{Addr: server.Addr(), Password: "wrong"})
	if err == nil || rejected != nil {
		t.Errorf("client = %v, err = %v; want nil and an error for a wrong password", rejected, err)
	}
}
