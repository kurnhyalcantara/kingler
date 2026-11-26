package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kurnhyalcantara/kingler/pkg/platform/inbox"
	"github.com/kurnhyalcantara/kingler/pkg/platform/kafka"
	"github.com/kurnhyalcantara/kingler/pkg/platform/outbox"
)

// These tests need PostgreSQL; set KINGLER_TEST_POSTGRES_DSN to run them, e.g.
//
//	docker run --rm -e POSTGRES_PASSWORD=x -p 5432:5432 postgres
//	KINGLER_TEST_POSTGRES_DSN=postgres://postgres:x@localhost:5432/postgres?sslmode=disable go test ./...
//
// Kafka is the in-memory kfake cluster.

const topic = "orders"

func setup(t *testing.T) (*pgxpool.Pool, *kgo.Client, []string) {
	t.Helper()
	dsn := os.Getenv("KINGLER_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("KINGLER_TEST_POSTGRES_DSN not set")
	}
	ctx := context.Background()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, `DROP TABLE IF EXISTS outbox, processed_events`); err != nil {
		t.Fatalf("drop: %v", err)
	}
	for _, ddl := range []string{outbox.Schema, inbox.Schema} {
		if _, err := pool.Exec(ctx, ddl); err != nil {
			t.Fatalf("schema: %v", err)
		}
	}

	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, topic))
	if err != nil {
		t.Fatalf("kfake: %v", err)
	}
	t.Cleanup(cluster.Close)
	brokers := cluster.ListenAddrs()
	client, err := kafka.New(ctx, kafka.Config{Brokers: brokers})
	if err != nil {
		t.Fatalf("kafka: %v", err)
	}
	t.Cleanup(client.Close)
	return pool, client, brokers
}

func insert(t *testing.T, pool *pgxpool.Pool, commit bool, events ...outbox.Event) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := outbox.Insert(ctx, tx, events...); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if commit {
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit: %v", err)
		}
	}
}

func startRelay(t *testing.T, pool *pgxpool.Pool, client *kgo.Client) {
	t.Helper()
	relay, err := outbox.NewRelay(outbox.RelayConfig{Pool: pool, Client: client, PollInterval: 100 * time.Millisecond})
	if err != nil {
		t.Fatalf("relay: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- relay.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("relay.Run: %v", err)
		}
	})
}

// consumeN reads n records from the topic with a fresh group.
func consumeN(t *testing.T, brokers []string, n int) []*kgo.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	defer cl.Close()
	var recs []*kgo.Record
	for len(recs) < n {
		f := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("got %d records, want %d", len(recs), n)
		}
		recs = append(recs, f.Records()...)
	}
	return recs
}

func unsent(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE sent_at IS NULL`).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

func TestRelayPublishesCommittedOnly(t *testing.T) {
	pool, client, brokers := setup(t)

	insert(t, pool, false, outbox.Event{Topic: topic, Key: "rolled-back", Payload: []byte("x")})
	var events []outbox.Event
	for i := range 5 {
		events = append(events, outbox.Event{Topic: topic, Key: "o-1", Payload: fmt.Appendf(nil, "%d", i)})
	}
	insert(t, pool, true, events...)
	startRelay(t, pool, client)

	recs := consumeN(t, brokers, 5)
	for i, r := range recs {
		if string(r.Key) != "o-1" {
			t.Fatalf("record %d key = %q; rolled-back event leaked?", i, r.Key)
		}
		if string(r.Value) != fmt.Sprint(i) {
			t.Fatalf("record %d value = %q, want %d (order broken)", i, r.Value, i)
		}
		if _, err := inbox.EventID(r); err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	for unsent(t, pool) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("events not marked sent")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestRelaySingleLeader(t *testing.T) {
	pool, client, brokers := setup(t)
	startRelay(t, pool, client)
	startRelay(t, pool, client) // standby

	for i := range 20 {
		insert(t, pool, true, outbox.Event{Topic: topic, Key: "o-1", Payload: fmt.Appendf(nil, "%d", i)})
	}
	recs := consumeN(t, brokers, 20)
	for i, r := range recs {
		if string(r.Value) != fmt.Sprint(i) {
			t.Fatalf("record %d value = %q (duplicate or out of order)", i, r.Value)
		}
	}
}

func TestInboxProcessOnce(t *testing.T) {
	pool, _, _ := setup(t)
	ctx := context.Background()
	id := uuid.New()

	var mu sync.Mutex
	calls := 0
	fn := func(pgx.Tx) error { mu.Lock(); calls++; mu.Unlock(); return nil }

	for i, want := range []bool{true, false} {
		processed, err := inbox.Process(ctx, pool, "test", id, fn)
		if err != nil || processed != want {
			t.Fatalf("call %d: processed=%v err=%v, want %v", i, processed, err, want)
		}
	}
	if calls != 1 {
		t.Fatalf("fn called %d times, want 1", calls)
	}

	// A different consumer processes the same event independently.
	if processed, err := inbox.Process(ctx, pool, "other", id, fn); err != nil || !processed {
		t.Fatalf("other consumer: processed=%v err=%v", processed, err)
	}

	// A failing fn rolls back the inbox record, so the event is retried.
	failing := uuid.New()
	boom := errors.New("boom")
	if _, err := inbox.Process(ctx, pool, "test", failing, func(pgx.Tx) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if processed, err := inbox.Process(ctx, pool, "test", failing, fn); err != nil || !processed {
		t.Fatalf("retry after failure: processed=%v err=%v", processed, err)
	}
}
