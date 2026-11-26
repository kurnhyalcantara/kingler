package outbox

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type execCall struct {
	sql  string
	args []any
}

type fakeExecer struct{ calls []execCall }

func (f *fakeExecer) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	f.calls = append(f.calls, execCall{sql, args})
	return pgconn.CommandTag{}, nil
}

var testTraceID = trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

func withTraceContext(t *testing.T) context.Context {
	t.Helper()
	prev := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTextMapPropagator(prev) })
	return trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: testTraceID, SpanID: trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8}, TraceFlags: trace.FlagsSampled,
	}))
}

func TestInsert(t *testing.T) {
	ctx := withTraceContext(t)
	db := &fakeExecer{}

	err := Insert(ctx, db,
		Event{Topic: "a", Key: "k1", Payload: []byte("p"), Headers: map[string]string{"type": "created"}},
		Event{Topic: "b"},
	)
	if err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if len(db.calls) != 3 {
		t.Fatalf("got %d exec calls, want 2 inserts + 1 notify", len(db.calls))
	}
	if !strings.Contains(db.calls[2].sql, "pg_notify") {
		t.Fatalf("last call should notify the relay, got %q", db.calls[2].sql)
	}

	first := db.calls[0].args
	if id := first[0].(uuid.UUID); id == uuid.Nil {
		t.Fatal("event ID was not generated")
	}
	headers := first[4].(map[string]string)
	if headers["type"] != "created" {
		t.Fatalf("custom header lost: %v", headers)
	}
	if !strings.Contains(headers["traceparent"], testTraceID.String()) {
		t.Fatalf("trace context not stored: %v", headers)
	}

	if p := db.calls[1].args[3].([]byte); p == nil {
		t.Fatal("nil payload must be stored as empty bytes (NOT NULL column)")
	}
}

func TestInsertRequiresTopic(t *testing.T) {
	db := &fakeExecer{}
	if err := Insert(context.Background(), db, Event{}); err == nil {
		t.Fatal("expected error without Topic")
	}
	if len(db.calls) != 0 {
		t.Fatal("nothing should be written for an invalid event")
	}
}

func TestInsertNoEvents(t *testing.T) {
	db := &fakeExecer{}
	if err := Insert(context.Background(), db); err != nil || len(db.calls) != 0 {
		t.Fatalf("err %v, calls %d", err, len(db.calls))
	}
}

func TestToRecord(t *testing.T) {
	ctx := withTraceContext(t)
	headers := map[string]string{}
	otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(headers))
	id := uuid.New()

	rec := toRecord(context.Background(), id, "orders", "o-1", []byte("v"), headers)
	if rec.Topic != "orders" || string(rec.Key) != "o-1" || string(rec.Value) != "v" {
		t.Fatalf("unexpected record: %+v", rec)
	}
	if got := trace.SpanContextFromContext(rec.Context).TraceID(); got != testTraceID {
		t.Fatalf("record context trace = %s, want %s", got, testTraceID)
	}
	found := map[string]string{}
	for _, h := range rec.Headers {
		found[h.Key] = string(h.Value)
	}
	if found[HeaderEventID] != id.String() || found["traceparent"] == "" {
		t.Fatalf("headers = %v", found)
	}

	if rec := toRecord(context.Background(), id, "orders", "", nil, nil); rec.Key != nil {
		t.Fatal("empty key must produce a nil record key")
	}
}

func TestNewRelayValidation(t *testing.T) {
	if _, err := NewRelay(RelayConfig{}); err == nil {
		t.Fatal("expected error without Pool and Client")
	}
}

func TestRelayDefaults(t *testing.T) {
	c := RelayConfig{}.applyDefaults()
	if c.BatchSize != 100 || c.PollInterval.Seconds() != 1 || c.Retention.Hours() != 72 ||
		c.LockKey != DefaultLockKey || c.Logger == nil {
		t.Fatalf("unexpected defaults: %+v", c)
	}
}

func TestSchemaEmbedded(t *testing.T) {
	if !strings.Contains(Schema, "CREATE TABLE IF NOT EXISTS outbox") {
		t.Fatal("Schema not embedded")
	}
}
