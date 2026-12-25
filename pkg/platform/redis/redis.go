// Package redis membuka client Redis.
package redis

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

type Config struct {
	Addr        string
	Password    string
	DB          int
	DialTimeout time.Duration
}

func (c *Config) applyDefaults() {
	c.DialTimeout = cmp.Or(c.DialTimeout, 5*time.Second)
}

func NewClient(ctx context.Context, cfg Config) (rds *goredis.Client, err error) {
	cfg.applyDefaults()
	rds = goredis.NewClient(&goredis.Options{
		Addr:        cfg.Addr,
		Password:    cfg.Password,
		DB:          cfg.DB,
		DialTimeout: cfg.DialTimeout,
		// Tanpa ini go-redis mengabaikan deadline context saat membaca dan menulis.
		ContextTimeoutEnabled: true,
	})

	err = rds.Ping(ctx).Err()
	if err != nil {
		err = errors.Join(fmt.Errorf("redis: ping %s: %w", cfg.Addr, err), rds.Close())
		rds = nil
	}

	return
}
