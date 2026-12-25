package outbox

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"github.com/kurnhyalcantara/kingler/internal/backoff"
	"github.com/kurnhyalcantara/kingler/pkg/platform/kafka"
)

const lockID int64 = 0x6b696e676c6572

var errPublish = errors.New("publish failed")

type (
	Publisher interface {
		Publish(ctx context.Context, records []kafka.Record) error
	}

	RelayConfig struct {
		BatchSize       int
		PollInterval    time.Duration
		StandbyInterval time.Duration
		RetryMin        time.Duration
		RetryMax        time.Duration
		Retention       time.Duration
		CleanupInterval time.Duration
	}

	Relay struct {
		pool      *pgxpool.Pool
		publisher Publisher
		cfg       RelayConfig
		log       *slog.Logger
	}
)

func (c *RelayConfig) applyDefaults() {
	c.BatchSize = cmp.Or(c.BatchSize, 100)
	c.PollInterval = cmp.Or(c.PollInterval, time.Second)
	c.StandbyInterval = cmp.Or(c.StandbyInterval, 5*time.Second)
	c.RetryMin = cmp.Or(c.RetryMin, time.Second)
	c.RetryMax = cmp.Or(c.RetryMax, 30*time.Second)
	c.Retention = cmp.Or(c.Retention, 72*time.Hour)
	c.CleanupInterval = cmp.Or(c.CleanupInterval, time.Hour)
}

func NewRelay(pool *pgxpool.Pool, publisher Publisher, cfg RelayConfig, log *slog.Logger) *Relay {
	cfg.applyDefaults()
	return &Relay{pool: pool, publisher: publisher, cfg: cfg, log: log}
}

// Run memakai satu koneksi pool selama menjadi relay aktif.
func (r *Relay) Run(ctx context.Context) error {
	publishErrors, unregister, err := r.registerMetrics()
	if err != nil {
		return err
	}
	defer unregister()

	for ctx.Err() == nil {
		err = r.lead(ctx, publishErrors)
		if err != nil && ctx.Err() == nil {
			r.log.ErrorContext(ctx, "outbox relay interrupted", "error", err)
		}
		backoff.Sleep(ctx, r.cfg.StandbyInterval)
	}
	return nil
}

// lead langsung selesai tanpa error bila relay lain sedang aktif.
func (r *Relay) lead(ctx context.Context, publishErrors metric.Int64Counter) error {
	conn, err := r.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire connection: %w", err)
	}
	defer conn.Release()

	var leader bool
	err = conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, lockID).Scan(&leader)
	if err != nil {
		return fmt.Errorf("acquire leadership: %w", err)
	}
	if !leader {
		return nil
	}
	// Advisory lock melekat pada koneksi, jadi koneksinya ditutup, bukan dikembalikan ke pool.
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = conn.Conn().Close(closeCtx)
	}()

	r.log.InfoContext(ctx, "outbox relay active")
	retry := backoff.Backoff{Min: r.cfg.RetryMin, Max: r.cfg.RetryMax}
	var cleanedAt time.Time
	for ctx.Err() == nil {
		sent, err := r.publishBatch(ctx, conn.Conn())
		if errors.Is(err, errPublish) && ctx.Err() == nil {
			publishErrors.Add(ctx, 1)
			r.log.ErrorContext(ctx, "outbox publish failed, retrying", "error", err)
			retry.Wait(ctx)
			continue
		}
		if err != nil {
			return err
		}
		retry.Reset()

		if time.Since(cleanedAt) >= r.cfg.CleanupInterval {
			_, err = conn.Exec(ctx, `DELETE FROM outbox WHERE sent_at < now() - make_interval(secs => $1)`, r.cfg.Retention.Seconds())
			if err != nil {
				return fmt.Errorf("clean up sent events: %w", err)
			}
			cleanedAt = time.Now()
		}
		if sent < r.cfg.BatchSize {
			backoff.Sleep(ctx, r.cfg.PollInterval)
		}
	}
	return nil
}

func (r *Relay) publishBatch(ctx context.Context, conn *pgx.Conn) (sent int, err error) {
	rows, err := conn.Query(ctx,
		`SELECT id, topic, key, payload, headers FROM outbox WHERE sent_at IS NULL ORDER BY id LIMIT $1`, r.cfg.BatchSize)
	if err != nil {
		err = fmt.Errorf("read outbox: %w", err)
		return
	}
	var (
		id      int64
		rec     kafka.Record
		ids     []int64
		records []kafka.Record
	)
	_, err = pgx.ForEachRow(rows, []any{&id, &rec.Topic, &rec.Key, &rec.Value, &rec.Headers}, func() error {
		ids = append(ids, id)
		records = append(records, rec)
		rec = kafka.Record{}
		return nil
	})
	if err != nil {
		err = fmt.Errorf("read outbox: %w", err)
		return
	}
	if len(records) == 0 {
		return
	}

	err = r.publisher.Publish(ctx, records)
	if err != nil {
		err = fmt.Errorf("%w: %w", errPublish, err)
		return
	}
	_, err = conn.Exec(ctx, `UPDATE outbox SET sent_at = now() WHERE id = ANY($1)`, ids)
	if err != nil {
		err = fmt.Errorf("mark events as sent: %w", err)
		return
	}
	sent = len(records)
	return
}

// registerMetrics mengukur umur event dari semua instance, supaya alert tetap
// berbunyi walaupun tidak ada relay yang aktif.
func (r *Relay) registerMetrics() (publishErrors metric.Int64Counter, unregister func(), err error) {
	meter := otel.Meter("github.com/kurnhyalcantara/kingler/pkg/platform/outbox")
	publishErrors, err = meter.Int64Counter("outbox.publish_errors")
	if err != nil {
		err = fmt.Errorf("outbox: %w", err)
		return
	}
	age, err := meter.Float64ObservableGauge("outbox.oldest_unsent_age", metric.WithUnit("s"))
	if err != nil {
		err = fmt.Errorf("outbox: %w", err)
		return
	}
	registration, err := meter.RegisterCallback(func(ctx context.Context, observer metric.Observer) error {
		var seconds float64
		err := r.pool.QueryRow(ctx, `SELECT extract(epoch FROM now() - created_at)::float8
			FROM outbox WHERE sent_at IS NULL ORDER BY id LIMIT 1`).Scan(&seconds)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("outbox: measure oldest unsent event: %w", err)
		}
		observer.ObserveFloat64(age, seconds)
		return nil
	}, age)
	if err != nil {
		err = fmt.Errorf("outbox: %w", err)
		return
	}
	unregister = func() { _ = registration.Unregister() }
	return
}
