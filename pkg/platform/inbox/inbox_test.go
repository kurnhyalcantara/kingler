package inbox

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kurnhyalcantara/kingler/pkg/platform/outbox"
)

func TestEventID(t *testing.T) {
	id := uuid.New()
	got, err := EventID(&kgo.Record{Headers: []kgo.RecordHeader{
		{Key: "traceparent", Value: []byte("x")},
		{Key: outbox.HeaderEventID, Value: []byte(id.String())},
	}})
	if err != nil || got != id {
		t.Fatalf("got %s, %v; want %s", got, err, id)
	}

	if _, err := EventID(&kgo.Record{}); err == nil {
		t.Fatal("expected error for missing header")
	}
	if _, err := EventID(&kgo.Record{Headers: []kgo.RecordHeader{{Key: outbox.HeaderEventID, Value: []byte("nope")}}}); err == nil {
		t.Fatal("expected error for malformed header")
	}
}

func TestProcessValidation(t *testing.T) {
	noop := func(pgx.Tx) error { return nil }
	if _, err := Process(context.Background(), nil, "", uuid.New(), noop); err == nil {
		t.Fatal("expected error without consumer")
	}
	if _, err := Process(context.Background(), nil, "c", uuid.Nil, noop); err == nil {
		t.Fatal("expected error without event ID")
	}
}

func TestSchemaEmbedded(t *testing.T) {
	if !strings.Contains(Schema, "processed_events") {
		t.Fatal("Schema not embedded")
	}
}
