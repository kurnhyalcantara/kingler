package postgres

import (
	"strings"
	"testing"
	"time"
)

func TestPoolConfigKeepsSpecialCharacters(t *testing.T) {
	cfg, err := poolConfig(Config{
		Host: "db", Port: 5433, User: "us er", Password: "p@ss/w:rd?#%", Database: "temtem", MaxConns: 7,
	})
	if err != nil {
		t.Fatal(err)
	}
	conn := cfg.ConnConfig
	if conn.Host != "db" || conn.Port != 5433 || conn.User != "us er" || conn.Password != "p@ss/w:rd?#%" || conn.Database != "temtem" {
		t.Errorf("host=%s port=%d user=%s database=%s: a value was changed", conn.Host, conn.Port, conn.User, conn.Database)
	}
	if cfg.MaxConns != 7 || cfg.MaxConnLifetime != time.Hour {
		t.Errorf("max_conns=%d lifetime=%s", cfg.MaxConns, cfg.MaxConnLifetime)
	}
}

func TestErrorsDoNotLeakThePassword(t *testing.T) {
	for name, cfg := range map[string]Config{
		"bad ssl mode": {Host: "db", Port: 5432, User: "u", Password: "hunter2", SSLMode: "nope"},
		"unreachable":  {Host: "127.0.0.1", Port: 1, User: "u", Password: "hunter2"},
	} {
		t.Run(name, func(t *testing.T) {
			pool, err := NewPool(t.Context(), cfg)
			if err == nil {
				t.Fatal("expected an error")
			}
			if pool != nil {
				t.Error("pool must be nil on error")
			}
			if strings.Contains(err.Error(), "hunter2") {
				t.Errorf("error leaks the password: %v", err)
			}
		})
	}
}

func TestPoolConfigDefaults(t *testing.T) {
	cfg, err := poolConfig(Config{Host: "db", User: "u", Database: "temtem"})
	if err != nil {
		t.Fatal(err)
	}
	conn := cfg.ConnConfig
	if conn.Port != 5432 || conn.TLSConfig != nil || conn.ConnectTimeout != 5*time.Second {
		t.Errorf("port=%d tls=%v connect_timeout=%s", conn.Port, conn.TLSConfig != nil, conn.ConnectTimeout)
	}
	if cfg.MaxConns != 10 || cfg.MaxConnLifetime != time.Hour {
		t.Errorf("max_conns=%d lifetime=%s", cfg.MaxConns, cfg.MaxConnLifetime)
	}
}
