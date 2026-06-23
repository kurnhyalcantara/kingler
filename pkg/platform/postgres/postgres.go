// Package postgres initializes the PostgreSQL connection pool.
//
// Configuration is a single Config struct, the source of truth:
//
//	pool, err := postgres.New(ctx, postgres.Config{
//		DSN:      cfg.DSN(),
//		MaxConns: 20,
//	})
package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Config holds the connection pool settings.
type Config struct {
	DSN             string
	MaxConns        int32
	MinConns        int32
	MaxConnLifetime time.Duration
}

// applyDefaults fills unset fields with sensible defaults.
func (c Config) applyDefaults() Config {
	if c.MaxConns == 0 {
		c.MaxConns = 10
	}
	if c.MinConns == 0 {
		c.MinConns = 2
	}
	if c.MaxConnLifetime == 0 {
		c.MaxConnLifetime = time.Hour
	}
	return c
}

// New creates a pgx connection pool from cfg and verifies connectivity.
// cfg.DSN is required.
func New(ctx context.Context, cfg Config) (*pgxpool.Pool, error) {
	cfg = cfg.applyDefaults()
	if cfg.DSN == "" {
		return nil, fmt.Errorf("postgres: DSN is required")
	}

	poolCfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("postgres: parse config: %w", err)
	}
	poolCfg.MaxConns = cfg.MaxConns
	poolCfg.MinConns = cfg.MinConns
	poolCfg.MaxConnLifetime = cfg.MaxConnLifetime

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("postgres: create pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: ping: %w", err)
	}
	return pool, nil
}
