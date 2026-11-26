// Package outbox implements the transactional outbox pattern on PostgreSQL:
// events are written to the outbox table in the same transaction as the
// business data, and a Relay publishes them to Kafka afterwards (at-least-once).
//
// Writing an event, inside the caller's own transaction:
//
//	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
//		if _, err := tx.Exec(ctx, `INSERT INTO orders ...`); err != nil {
//			return err
//		}
//		return outbox.Insert(ctx, tx, outbox.Event{
//			Topic:   "order.created",
//			Key:     order.ID,
//			Payload: payload,
//		})
//	})
//
// Publishing, as a worker of the service runner:
//
//	relay, err := outbox.NewRelay(outbox.RelayConfig{Pool: pool, Client: kafkaClient})
//	kgrpc.Run(ctx, kgrpc.RunnerConfig{..., Workers: []func(context.Context) error{relay.Run}})
//
// The table definition is exported as Schema for the service's migrations.
package outbox

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"maps"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// Schema is the DDL for the outbox table. Services apply it with their own
// migration tool; this package never runs migrations.
//
//go:embed schema.sql
var Schema string

// HeaderEventID is the Kafka record header carrying Event.ID, which consumers
// use for de-duplication (see the inbox package).
const HeaderEventID = "event_id"

// notifyChannel is the LISTEN/NOTIFY channel used to wake the relay early.
const notifyChannel = "kingler_outbox"

// Event is a message to publish to Kafka.
type Event struct {
	// ID uniquely identifies the event; generated when zero.
	ID uuid.UUID
	// Topic is the destination Kafka topic. Required.
	Topic string
	// Key is the Kafka record key, typically the aggregate ID. Records with the
	// same key go to the same partition and keep their order. Empty means no
	// key.
	Key string
	// Payload is the record value, in any encoding.
	Payload []byte
	// Headers are extra record headers. The trace context of ctx is added
	// automatically.
	Headers map[string]string
}

// Execer is satisfied by pgx.Tx (and pgx.Conn / pgxpool.Pool).
type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Insert stores events in the outbox. db must be the transaction that also
// writes the business data, otherwise the outbox guarantees are lost. The trace
// context of ctx is stored with each event so the relay can continue the trace.
func Insert(ctx context.Context, db Execer, events ...Event) error {
	if len(events) == 0 {
		return nil
	}
	for _, ev := range events {
		if ev.Topic == "" {
			return errors.New("outbox: event Topic is required")
		}
		if ev.ID == uuid.Nil {
			ev.ID = uuid.New()
		}
		if ev.Payload == nil {
			ev.Payload = []byte{} // column is NOT NULL
		}
		headers := make(map[string]string, len(ev.Headers)+2)
		maps.Copy(headers, ev.Headers)
		otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(headers))

		if _, err := db.Exec(ctx,
			`INSERT INTO outbox (event_id, topic, key, payload, headers) VALUES ($1, $2, $3, $4, $5)`,
			ev.ID, ev.Topic, ev.Key, ev.Payload, headers,
		); err != nil {
			return fmt.Errorf("outbox: insert event %s: %w", ev.ID, err)
		}
	}
	// Delivered on commit only; wakes the relay without waiting for the poll.
	if _, err := db.Exec(ctx, `SELECT pg_notify($1, '')`, notifyChannel); err != nil {
		return fmt.Errorf("outbox: notify: %w", err)
	}
	return nil
}
