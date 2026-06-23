// Package redis initializes the Redis client.
//
// Configuration is a single Config struct, the source of truth:
//
//	client, err := redis.New(ctx, redis.Config{
//		Addr:     cfg.Addr,
//		Password: cfg.Password,
//	})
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

// applyDefaults fills unset fields with sensible defaults.
func (c Config) applyDefaults() Config {
	if c.Addr == "" {
		c.Addr = "localhost:6379"
	}
	return c
}

// New creates a Redis client from cfg and verifies connectivity.
func New(ctx context.Context, cfg Config) (*redis.Client, error) {
	cfg = cfg.applyDefaults()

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
