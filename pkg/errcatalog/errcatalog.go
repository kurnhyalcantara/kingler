// Package errcatalog me-resolve title dan detail respons dari tabel rc_feature dan rc_general.
package errcatalog

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
)

const (
	featureQuery = `SELECT title, description FROM rc_feature WHERE rc = $1 AND type = $2`
	generalQuery = `SELECT title, description FROM rc_general WHERE rc = $1`
)

var (
	fallbackSuccess = Message{
		Title:  "Sukses",
		Detail: "Permintaan Anda berhasil diproses.",
	}
	fallbackError = Message{
		Title:  "Terjadi Kesalahan",
		Detail: "Kami belum dapat memproses permintaan Anda. Silakan coba beberapa saat lagi. Jika masih terjadi, hubungi layanan bantuan.",
	}
)

type (
	Message struct {
		Title  string
		Detail string
	}

	Config struct {
		TTL          time.Duration
		QueryTimeout time.Duration
		CacheTimeout time.Duration
	}

	Catalog struct {
		db       *sql.DB
		rds      *goredis.Client
		cacheKey string
		cfg      Config
		log      *slog.Logger
	}

	lookup struct {
		field string
		query string
		args  []any
	}

	cacheEntry struct {
		Found  bool   `json:"found"`
		Title  string `json:"title,omitempty"`
		Detail string `json:"detail,omitempty"`
	}
)

func (c *Config) applyDefaults() {
	c.TTL = cmp.Or(c.TTL, 10*time.Minute)
	c.QueryTimeout = cmp.Or(c.QueryTimeout, time.Second)
	c.CacheTimeout = cmp.Or(c.CacheTimeout, 200*time.Millisecond)
}

func New(db *sql.DB, rds *goredis.Client, service string, cfg Config, log *slog.Logger) *Catalog {
	cfg.applyDefaults()
	return &Catalog{db: db, rds: rds, cacheKey: service + ":errcatalog", cfg: cfg, log: log}
}

func (c *Catalog) Resolve(ctx context.Context, rc, feature string) Message {
	ctx = context.WithoutCancel(ctx)

	var lookups []lookup
	if feature != "" {
		lookups = append(lookups, lookup{field: rc + "|" + feature, query: featureQuery, args: []any{rc, feature}})
	}
	lookups = append(lookups, lookup{field: rc, query: generalQuery, args: []any{rc}})

	cached, cacheUp := c.readCache(ctx, lookups)
	for _, l := range lookups {
		entry, hit := cached[l.field]
		if !hit {
			var err error
			entry, err = c.queryDB(ctx, l)
			if err != nil {
				c.log.ErrorContext(ctx, "response catalog query failed", "field", l.field, "error", err)
				continue
			}
			if cacheUp {
				c.writeCache(ctx, l.field, entry)
			}
		}
		if entry.Found {
			return Message{Title: entry.Title, Detail: entry.Detail}
		}
	}

	if rc == apperror.CodeSuccess {
		return fallbackSuccess
	}
	return fallbackError
}

func (c *Catalog) readCache(ctx context.Context, lookups []lookup) (entries map[string]cacheEntry, up bool) {
	fields := make([]string, len(lookups))
	for i, l := range lookups {
		fields[i] = l.field
	}
	ctx, cancel := context.WithTimeout(ctx, c.cfg.CacheTimeout)
	defer cancel()
	values, err := c.rds.HMGet(ctx, c.cacheKey, fields...).Result()
	if err != nil {
		c.log.WarnContext(ctx, "response catalog cache read failed", "error", err)
		return
	}

	up = true
	entries = map[string]cacheEntry{}
	for i, value := range values {
		raw, ok := value.(string)
		if !ok {
			continue
		}
		var entry cacheEntry
		err = json.Unmarshal([]byte(raw), &entry)
		if err != nil {
			c.log.WarnContext(ctx, "response catalog cache entry ignored", "field", fields[i], "error", err)
			continue
		}
		entries[fields[i]] = entry
	}
	return
}

func (c *Catalog) writeCache(ctx context.Context, field string, entry cacheEntry) {
	raw, err := json.Marshal(entry)
	if err == nil {
		ctx, cancel := context.WithTimeout(ctx, c.cfg.CacheTimeout)
		defer cancel()
		_, err = c.rds.TxPipelined(ctx, func(p goredis.Pipeliner) error {
			p.HSet(ctx, c.cacheKey, field, raw)
			p.ExpireNX(ctx, c.cacheKey, c.cfg.TTL)
			return nil
		})
	}
	if err != nil {
		c.log.WarnContext(ctx, "response catalog cache write failed", "field", field, "error", err)
	}
}

func (c *Catalog) queryDB(ctx context.Context, l lookup) (entry cacheEntry, err error) {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.QueryTimeout)
	defer cancel()
	err = c.db.QueryRowContext(ctx, l.query, l.args...).Scan(&entry.Title, &entry.Detail)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
		return
	}
	entry.Found = err == nil
	return
}
