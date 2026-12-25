// Package outbox menulis domain event ke tabel outbox dan mempublikasikannya ke Kafka.
package outbox

import (
	"context"
	_ "embed" // skema standar
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/kurnhyalcantara/kingler/pkg/event"
	"github.com/kurnhyalcantara/kingler/pkg/platform/postgres"
)

//go:embed schema.sql
var Schema string

var ErrNoTransaction = errors.New("outbox: event must be written inside a transaction")

type (
	Message struct {
		Topic         string
		Key           string
		EventType     string
		EventVersion  string
		AggregateType string
		AggregateID   string
		OccurredAt    time.Time
		Payload       any
	}

	Writer struct {
		service string
	}
)

func NewWriter(service string) *Writer {
	return &Writer{service: service}
}

// Write wajib dipanggil di dalam postgres.Transactor.WithinTx, agar event dan
// perubahan data tersimpan bersama atau batal bersama.
func (w *Writer) Write(ctx context.Context, msg Message) error {
	tx, ok := postgres.TxFromContext(ctx)
	if !ok {
		return ErrNoTransaction
	}

	id, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("outbox: generate event_id: %w", err)
	}
	payload, err := json.Marshal(msg.Payload)
	if err != nil {
		return fmt.Errorf("outbox: encode payload: %w", err)
	}

	correlationID := id.String()
	sc := trace.SpanContextFromContext(ctx)
	if sc.HasTraceID() {
		correlationID = sc.TraceID().String()
	}
	envelope, err := json.Marshal(event.Envelope{
		EventID:       id.String(),
		EventType:     msg.EventType,
		EventVersion:  msg.EventVersion,
		OccurredAt:    msg.OccurredAt.UTC(),
		AggregateType: msg.AggregateType,
		AggregateID:   msg.AggregateID,
		CorrelationID: correlationID,
		SourceService: w.service,
		Payload:       payload,
	})
	if err != nil {
		return fmt.Errorf("outbox: encode envelope: %w", err)
	}

	headers := propagation.MapCarrier{"event_id": id.String(), "event_type": msg.EventType}
	otel.GetTextMapPropagator().Inject(ctx, headers)
	_, err = tx.Exec(ctx,
		`INSERT INTO outbox (event_id, topic, key, payload, headers) VALUES ($1, $2, $3, $4, $5)`,
		id.String(), msg.Topic, msg.Key, envelope, headers)
	if err != nil {
		return fmt.Errorf("outbox: insert: %w", err)
	}
	return nil
}
