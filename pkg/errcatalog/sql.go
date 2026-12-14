package errcatalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// Table names are a convention shared by every service and feature, so they
// are fixed rather than configurable.
const (
	// TableFeature holds messages scoped to a feature type. Columns:
	// rc, type, title, description. Resolved by (rc, type).
	TableFeature = "rc_feature"
	// TableGeneral holds messages shared by all features, including the
	// success code "00". Columns: rc, title, description. Resolved by rc.
	TableGeneral = "rc_general"
)

const defaultCacheTTL = 10 * time.Minute

// Placeholder selects the bind-parameter syntax of the target database.
type Placeholder int

const (
	// PlaceholderDollar uses $1, $2 (PostgreSQL).
	PlaceholderDollar Placeholder = iota
	// PlaceholderQuestion uses ? (MySQL, SQLite).
	PlaceholderQuestion
)

// SQLConfig configures the database-backed catalog.
type SQLConfig struct {
	// DB is an already-connected handle to the service's own database. The
	// catalog only runs SELECTs against TableFeature and TableGeneral and
	// never closes DB. Required.
	DB *sql.DB
	// Placeholder is the bind-parameter style. Defaults to PlaceholderDollar.
	Placeholder Placeholder
	// CacheTTL is how long a resolved message (including "not found") is kept
	// in memory. Zero means 10 minutes; a negative value disables caching.
	CacheTTL time.Duration
	// Default is returned when a code is in neither table, and fills empty
	// title/description columns. When zero, a generic message naming the code
	// is used.
	Default Message
	// Logger records query failures. Optional.
	Logger *slog.Logger
}

type cacheEntry struct {
	msg     Message
	expires time.Time
}

type sqlCatalog struct {
	db       *sql.DB
	qFeature string
	qGeneral string
	ttl      time.Duration
	def      Message
	log      *slog.Logger
	now      func() time.Time

	mu    sync.Mutex
	cache map[string]cacheEntry
}

// NewSQL returns a Catalog that resolves messages from the service database:
// first TableFeature by (rc, type), then TableGeneral by rc, then the
// default. A failing query is logged and treated as "not found" at that step
// (and not cached), so Lookup never fails.
func NewSQL(cfg *SQLConfig) (Catalog, error) {
	if cfg == nil || cfg.DB == nil {
		return nil, errors.New("errcatalog: SQLConfig.DB is required")
	}

	p1, p2 := "$1", "$2"
	if cfg.Placeholder == PlaceholderQuestion {
		p1, p2 = "?", "?"
	}
	ttl := cfg.CacheTTL
	if ttl == 0 {
		ttl = defaultCacheTTL
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}

	return &sqlCatalog{
		db:       cfg.DB,
		qFeature: fmt.Sprintf("SELECT title, description FROM %s WHERE rc = %s AND type = %s LIMIT 1", TableFeature, p1, p2),
		qGeneral: fmt.Sprintf("SELECT title, description FROM %s WHERE rc = %s LIMIT 1", TableGeneral, p1),
		ttl:      ttl,
		def:      cfg.Default,
		log:      log,
		now:      time.Now,
		cache:    map[string]cacheEntry{},
	}, nil
}

func (c *sqlCatalog) Lookup(ctx context.Context, feature, code string) Message {
	key := feature + "\x00" + code
	if msg, ok := c.cached(key); ok {
		return msg
	}

	var (
		msg       Message
		found     bool
		cacheable = true
	)
	if feature != "" {
		var ok bool
		var err error
		msg, ok, err = c.query(ctx, c.qFeature, code, feature)
		found, cacheable = ok, cacheable && err == nil
	}
	if !found {
		var ok bool
		var err error
		msg, ok, err = c.query(ctx, c.qGeneral, code)
		found, cacheable = ok, cacheable && err == nil
	}

	msg = c.complete(msg, found, code)
	if cacheable {
		c.store(key, msg)
	}
	return msg
}

// query returns (message, found, error). sql.ErrNoRows is "not found", not an
// error.
func (c *sqlCatalog) query(ctx context.Context, q string, args ...any) (Message, bool, error) {
	var title, desc sql.NullString
	err := c.db.QueryRowContext(ctx, q, args...).Scan(&title, &desc)
	if errors.Is(err, sql.ErrNoRows) {
		return Message{}, false, nil
	}
	if err != nil {
		c.log.Warn("errcatalog: query failed", slog.String("error", err.Error()))
		return Message{}, false, err
	}
	return Message{Title: title.String, Desc: desc.String}, true, nil
}

// complete fills missing text from the default so the result is always usable.
func (c *sqlCatalog) complete(msg Message, found bool, code string) Message {
	def := c.def
	if def == (Message{}) {
		def = Static{}.Lookup(context.Background(), "", code)
	}
	if !found {
		return def
	}
	if msg.Title == "" {
		msg.Title = def.Title
	}
	if msg.Desc == "" {
		msg.Desc = def.Desc
	}
	return msg
}

func (c *sqlCatalog) cached(key string) (Message, bool) {
	if c.ttl < 0 {
		return Message{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.cache[key]
	if !ok || !c.now().Before(e.expires) {
		delete(c.cache, key)
		return Message{}, false
	}
	return e.msg, true
}

func (c *sqlCatalog) store(key string, msg Message) {
	if c.ttl < 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cache[key] = cacheEntry{msg: msg, expires: c.now().Add(c.ttl)}
}
