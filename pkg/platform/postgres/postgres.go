// Package postgres membuka connection pool PostgreSQL.
package postgres

import (
	"cmp"
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Config struct {
	Host            string
	Port            int
	User            string
	Password        string
	Database        string
	SSLMode         string
	MaxConns        int32
	MinConns        int32
	MaxConnLifetime time.Duration
	ConnectTimeout  time.Duration
}

func (c *Config) applyDefaults() {
	c.Port = cmp.Or(c.Port, 5432)
	c.SSLMode = cmp.Or(c.SSLMode, "disable")
	c.MaxConns = cmp.Or(c.MaxConns, 10)
	c.MaxConnLifetime = cmp.Or(c.MaxConnLifetime, time.Hour)
	c.ConnectTimeout = cmp.Or(c.ConnectTimeout, 5*time.Second)
}

func NewPool(ctx context.Context, cfg Config) (pool *pgxpool.Pool, err error) {
	poolCfg, err := poolConfig(cfg)
	if err != nil {
		return
	}

	pool, err = pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		err = fmt.Errorf("postgres: open pool: %w", err)
		return
	}

	err = pool.Ping(ctx)
	if err != nil {
		pool.Close()
		pool = nil
		err = fmt.Errorf("postgres: ping %s: %w", poolCfg.ConnConfig.Host, err)
	}

	return
}

func poolConfig(cfg Config) (poolCfg *pgxpool.Config, err error) {
	cfg.applyDefaults()
	dsn := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(cfg.User, cfg.Password),
		Host:     net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Path:     cfg.Database,
		RawQuery: url.Values{"sslmode": {cfg.SSLMode}}.Encode(),
	}
	poolCfg, err = pgxpool.ParseConfig(dsn.String())
	if err != nil {
		err = fmt.Errorf("postgres parse config: %w", err)
		return
	}
	poolCfg.MaxConns = cfg.MaxConns
	poolCfg.MinConns = cfg.MinConns
	poolCfg.MaxConnLifetime = cfg.MaxConnLifetime
	poolCfg.ConnConfig.ConnectTimeout = cfg.ConnectTimeout
	return
}
