// Package postgres initializes the PostgreSQL connection pool.
//
// Configuration uses sensible defaults overridable by the consumer via
// functional options:
//
//	pool, err := postgres.New(ctx,
//		postgres.WithDSN(cfg.DSN()),
//		postgres.WithMaxConns(20),
//	)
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

func defaultConfig() Config {
	return Config{
		MaxConns:        10,
		MinConns:        2,
		MaxConnLifetime: time.Hour,
	}
}

// Option overrides a default Config value.
type Option func(*Config)

// WithDSN sets the connection string (required).
func WithDSN(dsn string) Option { return func(c *Config) { c.DSN = dsn } }

// WithMaxConns sets the maximum number of connections in the pool.
func WithMaxConns(n int32) Option { return func(c *Config) { c.MaxConns = n } }

// WithMinConns sets the minimum number of idle connections kept in the pool.
func WithMinConns(n int32) Option { return func(c *Config) { c.MinConns = n } }

// WithMaxConnLifetime sets the maximum lifetime of a connection.
func WithMaxConnLifetime(d time.Duration) Option { return func(c *Config) { c.MaxConnLifetime = d } }

// New creates a pgx connection pool from the given options and verifies
// connectivity. WithDSN is required.
func New(ctx context.Context, opts ...Option) (*pgxpool.Pool, error) {
	cfg := defaultConfig()
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.DSN == "" {
		return nil, fmt.Errorf("postgres: DSN is required (use WithDSN)")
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
