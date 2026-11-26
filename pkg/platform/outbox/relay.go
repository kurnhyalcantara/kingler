package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
)

// DefaultLockKey is the advisory-lock key used for relay leader election when
// RelayConfig.LockKey is zero. Services sharing one database (and one outbox
// table) share the lock; services with separate outbox tables in the same
// database must use distinct keys.
const DefaultLockKey int64 = 0x6b696e676c6572 // "kingler"

// RelayConfig configures the outbox relay.
type RelayConfig struct {
	// Pool is the database holding the outbox table. Required.
	Pool *pgxpool.Pool
	// Client produces to Kafka, typically from kafka.New. Required.
	Client *kgo.Client
	// BatchSize is the max events published per transaction. Defaults to 100.
	BatchSize int
	// PollInterval is how often the outbox is checked when no notification
	// arrives, and how often standby replicas retry leadership. Defaults to 1s.
	PollInterval time.Duration
	// Retention is how long published events are kept before deletion.
	// Defaults to 72h.
	Retention time.Duration
	// LockKey is the advisory-lock key for leader election. Defaults to
	// DefaultLockKey.
	LockKey int64
	// Logger records relay activity. Defaults to slog.Default().
	Logger *slog.Logger
}

func (c RelayConfig) applyDefaults() RelayConfig {
	if c.BatchSize <= 0 {
		c.BatchSize = 100
	}
	if c.PollInterval <= 0 {
		c.PollInterval = time.Second
	}
	if c.Retention <= 0 {
		c.Retention = 72 * time.Hour
	}
	if c.LockKey == 0 {
		c.LockKey = DefaultLockKey
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

const (
	maxErrBackoff   = 30 * time.Second
	cleanupInterval = 10 * time.Minute
)

// Relay publishes outbox events to Kafka. Only one relay per LockKey is active
// at a time (leader election via a PostgreSQL advisory lock), which keeps the
// per-key order of events; other replicas stand by.
//
// The leader holds one dedicated connection (for the lock and LISTEN) taken
// out of the pool, so the database may see Pool.MaxConns+1 connections.
type Relay struct {
	cfg       RelayConfig
	published metric.Int64Counter
	failures  metric.Int64Counter
}

// NewRelay validates cfg and registers the relay metrics:
// outbox.published, outbox.publish_errors and outbox.oldest_unsent_age.
func NewRelay(cfg RelayConfig) (*Relay, error) {
	cfg = cfg.applyDefaults()
	if cfg.Pool == nil {
		return nil, errors.New("outbox: relay Pool is required")
	}
	if cfg.Client == nil {
		return nil, errors.New("outbox: relay Client is required")
	}

	meter := otel.Meter("github.com/kurnhyalcantara/kingler/pkg/platform/outbox")
	published, err := meter.Int64Counter("outbox.published",
		metric.WithDescription("Outbox events published to Kafka."))
	if err != nil {
		return nil, fmt.Errorf("outbox: create metric: %w", err)
	}
	failures, err := meter.Int64Counter("outbox.publish_errors",
		metric.WithDescription("Failed outbox publish batches."))
	if err != nil {
		return nil, fmt.Errorf("outbox: create metric: %w", err)
	}
	_, err = meter.Float64ObservableGauge("outbox.oldest_unsent_age",
		metric.WithUnit("s"),
		metric.WithDescription("Age of the oldest unpublished outbox event; 0 when none."),
		metric.WithFloat64Callback(func(ctx context.Context, o metric.Float64Observer) error {
			var age float64
			err := cfg.Pool.QueryRow(ctx,
				`SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float8
				 FROM outbox WHERE sent_at IS NULL`).Scan(&age)
			if err != nil {
				return err
			}
			o.Observe(age)
			return nil
		}))
	if err != nil {
		return nil, fmt.Errorf("outbox: create metric: %w", err)
	}

	return &Relay{cfg: cfg, published: published, failures: failures}, nil
}

// Run competes for leadership and, while leader, publishes events until ctx is
// cancelled, then returns nil. Losing the leader connection triggers a new
// election. Its signature fits grpc.RunnerConfig.Workers.
func (r *Relay) Run(ctx context.Context) error {
	for {
		err := r.runOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			r.cfg.Logger.Warn("outbox relay leadership lost", "err", err)
		}
		if !sleep(ctx, r.cfg.PollInterval) {
			return nil
		}
	}
}

// runOnce tries to become leader and, if it succeeds, leads until ctx is done
// or the leader connection fails.
func (r *Relay) runOnce(ctx context.Context) error {
	pc, err := r.cfg.Pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("outbox: acquire leader connection: %w", err)
	}
	var leader bool
	if err := pc.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, r.cfg.LockKey).Scan(&leader); err != nil {
		pc.Release()
		return fmt.Errorf("outbox: try advisory lock: %w", err)
	}
	if !leader {
		pc.Release()
		return nil
	}

	// Take the connection out of the pool: closing it is the simplest way to
	// guarantee the session lock and LISTEN are gone afterwards.
	conn := pc.Hijack()
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()

	r.cfg.Logger.Info("outbox relay is leader")
	return r.lead(ctx, conn)
}

func (r *Relay) lead(ctx context.Context, conn *pgx.Conn) error {
	if _, err := conn.Exec(ctx, "LISTEN "+notifyChannel); err != nil {
		return fmt.Errorf("outbox: listen: %w", err)
	}

	backoff := r.cfg.PollInterval
	lastCleanup := time.Time{}
	for {
		n, err := r.publishBatch(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			r.failures.Add(ctx, 1)
			r.cfg.Logger.Error("outbox publish failed", "err", err, "retry_in", backoff)
			if !sleep(ctx, backoff) {
				return nil
			}
			backoff = min(backoff*2, maxErrBackoff)
			continue
		}
		backoff = r.cfg.PollInterval
		if n == r.cfg.BatchSize {
			continue // more may be waiting
		}

		if time.Since(lastCleanup) >= cleanupInterval {
			if err := r.cleanup(ctx); err != nil {
				r.cfg.Logger.Warn("outbox cleanup failed", "err", err)
			}
			lastCleanup = time.Now()
		}

		// Wait for a notification or the poll interval; a failure here means
		// the leader connection is broken.
		waitCtx, cancel := context.WithTimeout(ctx, r.cfg.PollInterval)
		_, err = conn.WaitForNotification(waitCtx)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("outbox: wait for notification: %w", err)
		}
	}
}

// publishBatch publishes up to BatchSize events in id order and marks them
// sent, all in one transaction. It returns the number of events published.
func (r *Relay) publishBatch(ctx context.Context) (int, error) {
	tx, err := r.cfg.Pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	rows, err := tx.Query(ctx,
		`SELECT id, event_id, topic, key, payload, headers
		 FROM outbox WHERE sent_at IS NULL
		 ORDER BY id LIMIT $1
		 FOR UPDATE SKIP LOCKED`, r.cfg.BatchSize)
	if err != nil {
		return 0, fmt.Errorf("select: %w", err)
	}
	var (
		ids     []int64
		records []*kgo.Record
	)
	for rows.Next() {
		var (
			id      int64
			eventID uuid.UUID
			topic   string
			key     string
			payload []byte
			headers map[string]string
		)
		if err := rows.Scan(&id, &eventID, &topic, &key, &payload, &headers); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan: %w", err)
		}
		ids = append(ids, id)
		records = append(records, toRecord(ctx, eventID, topic, key, payload, headers))
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("rows: %w", err)
	}
	if len(records) == 0 {
		return 0, nil
	}

	if err := r.cfg.Client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return 0, fmt.Errorf("produce: %w", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE outbox SET sent_at = now() WHERE id = ANY($1)`, ids); err != nil {
		return 0, fmt.Errorf("mark sent: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	r.published.Add(ctx, int64(len(records)))
	return len(records), nil
}

// toRecord builds the Kafka record. Its context is the trace context stored at
// Insert time, so the producer span (kotel) joins the original request trace;
// the stored headers are copied too, keeping the trace for clients without
// kotel hooks.
func toRecord(ctx context.Context, eventID uuid.UUID, topic, key string, payload []byte, headers map[string]string) *kgo.Record {
	rec := &kgo.Record{
		Topic:   topic,
		Value:   payload,
		Context: otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(headers)),
	}
	if key != "" {
		rec.Key = []byte(key)
	}
	rec.Headers = make([]kgo.RecordHeader, 0, len(headers)+1)
	rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: HeaderEventID, Value: []byte(eventID.String())})
	for k, v := range headers {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return rec
}

func (r *Relay) cleanup(ctx context.Context) error {
	_, err := r.cfg.Pool.Exec(ctx,
		`DELETE FROM outbox WHERE sent_at < now() - make_interval(secs => $1)`,
		r.cfg.Retention.Seconds())
	return err
}

// sleep waits for d or ctx; it reports false when ctx is done.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
