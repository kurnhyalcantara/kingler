// Package inbox makes Kafka consumers idempotent. Delivery from the outbox
// relay is at-least-once, so a consumer records each handled event ID in the
// processed_events table, in the same transaction as its own writes, and skips
// IDs it has already seen.
//
//	err := kafka.Consume(ctx, client, kafka.ConsumeConfig{
//		Handler: func(ctx context.Context, rec *kgo.Record) error {
//			id, err := inbox.EventID(rec)
//			if err != nil {
//				return err
//			}
//			_, err = inbox.Process(ctx, pool, "billing.order-created", id, func(tx pgx.Tx) error {
//				_, err := tx.Exec(ctx, `INSERT INTO invoices ...`)
//				return err
//			})
//			return err
//		},
//	})
//
// The table definition is exported as Schema for the service's migrations.
package inbox

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kurnhyalcantara/kingler/pkg/platform/outbox"
)

// Schema is the DDL for the processed_events table. Services apply it with
// their own migration tool; this package never runs migrations.
//
//go:embed schema.sql
var Schema string

// Beginner is satisfied by pgxpool.Pool and pgx.Conn.
type Beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Process runs fn exactly once per (consumer, eventID): it records the event
// and runs fn in one transaction. If the event was already processed, fn is
// not called and processed is false. consumer names the handling logic (e.g.
// "billing.order-created"), so one event can be processed by several handlers.
func Process(ctx context.Context, db Beginner, consumer string, eventID uuid.UUID, fn func(pgx.Tx) error) (processed bool, err error) {
	if consumer == "" {
		return false, errors.New("inbox: consumer is required")
	}
	if eventID == uuid.Nil {
		return false, errors.New("inbox: event ID is required")
	}
	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
			consumer, eventID)
		if err != nil {
			return fmt.Errorf("inbox: record event %s: %w", eventID, err)
		}
		if tag.RowsAffected() == 0 {
			return nil // duplicate
		}
		processed = true
		return fn(tx)
	})
	if err != nil {
		return false, err
	}
	return processed, nil
}

// EventID returns the event ID the outbox relay put in the record headers.
func EventID(rec *kgo.Record) (uuid.UUID, error) {
	for _, h := range rec.Headers {
		if h.Key == outbox.HeaderEventID {
			id, err := uuid.ParseBytes(h.Value)
			if err != nil {
				return uuid.Nil, fmt.Errorf("inbox: parse %s header: %w", outbox.HeaderEventID, err)
			}
			return id, nil
		}
	}
	return uuid.Nil, fmt.Errorf("inbox: record has no %s header", outbox.HeaderEventID)
}

// Execer is satisfied by pgxpool.Pool, pgx.Conn and pgx.Tx.
type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Purge deletes processed-event records older than olderThan. Keep olderThan
// well above the longest possible redelivery window (e.g. topic retention),
// or old duplicates could be processed again.
func Purge(ctx context.Context, db Execer, olderThan time.Duration) (int64, error) {
	tag, err := db.Exec(ctx,
		`DELETE FROM processed_events WHERE processed_at < now() - make_interval(secs => $1)`,
		olderThan.Seconds())
	if err != nil {
		return 0, fmt.Errorf("inbox: purge: %w", err)
	}
	return tag.RowsAffected(), nil
}
