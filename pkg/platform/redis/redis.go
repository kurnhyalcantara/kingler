// Package redis initializes the Redis client.
//
// Configuration uses sensible defaults overridable by the consumer via
// functional options:
//
//	client, err := redis.New(ctx,
//		redis.WithAddr(cfg.Addr),
//		redis.WithPassword(cfg.Password),
//	)
package redis

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// Config holds the Redis client settings.
type Config struct {
	Addr     string
	Password string
	DB       int
}

func defaultConfig() Config {
	return Config{Addr: "localhost:6379", DB: 0}
}

// Option overrides a default Config value.
type Option func(*Config)

// WithAddr sets the Redis server address (host:port).
func WithAddr(addr string) Option { return func(c *Config) { c.Addr = addr } }

// WithPassword sets the Redis auth password.
func WithPassword(password string) Option { return func(c *Config) { c.Password = password } }

// WithDB selects the Redis logical database.
func WithDB(db int) Option { return func(c *Config) { c.DB = db } }

// New creates a Redis client from the given options and verifies connectivity.
func New(ctx context.Context, opts ...Option) (*redis.Client, error) {
	cfg := defaultConfig()
	for _, o := range opts {
		o(&cfg)
	}

	client := redis.NewClient(&redis.Options{
		Addr:     cfg.Addr,
		Password: cfg.Password,
		DB:       cfg.DB,
	})
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("redis: ping: %w", err)
	}
	return client, nil
}
