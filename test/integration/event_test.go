// Package integration menguji outbox, inbox, dan Kafka dengan PostgreSQL sungguhan.
package integration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kfake"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/kurnhyalcantara/kingler/pkg/apperror"
	"github.com/kurnhyalcantara/kingler/pkg/event"
	"github.com/kurnhyalcantara/kingler/pkg/platform/inbox"
	"github.com/kurnhyalcantara/kingler/pkg/platform/kafka"
	"github.com/kurnhyalcantara/kingler/pkg/platform/outbox"
	"github.com/kurnhyalcantara/kingler/pkg/platform/postgres"
)

const topic = "test.events"

var (
	pool *pgxpool.Pool
	log  = slog.New(slog.DiscardHandler)

	fastRelay = outbox.RelayConfig{
		BatchSize: 2, PollInterval: 10 * time.Millisecond, StandbyInterval: 20 * time.Millisecond,
		RetryMin: 10 * time.Millisecond, RetryMax: 20 * time.Millisecond,
	}
)

type fakePublisher struct {
	mu       sync.Mutex
	failures int
	records  []kafka.Record
}

func (f *fakePublisher) Publish(_ context.Context, records []kafka.Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failures > 0 {
		f.failures--
		return errors.New("broker down")
	}
	f.records = append(f.records, records...)
	return nil
}

func (f *fakePublisher) keys() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var keys []string
	for _, rec := range f.records {
		keys = append(keys, rec.Key)
	}
	return keys
}

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "kingler-pg")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	// Hasil ekstrak dipakai ulang; mengekstrak dengan -race butuh sekitar 40 detik.
	cache, err := os.UserCacheDir()
	if err != nil {
		panic(err)
	}
	port, err := freePort(ctx)
	if err != nil {
		panic(err)
	}

	server := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
		Version(embeddedpostgres.V16).Port(port).RuntimePath(dir).
		BinariesPath(filepath.Join(cache, "kingler-test", "postgres-"+string(embeddedpostgres.V16))).Logger(io.Discard).
		Username("test").Password("test").Database("test"))
	err = server.Start()
	if err != nil {
		panic(err)
	}
	defer func() { _ = server.Stop() }()

	pool, err = postgres.NewPool(ctx, postgres.Config{
		Host: "localhost", Port: int(port), User: "test", Password: "test", Database: "test", MaxConns: 20,
	})
	if err != nil {
		panic(err)
	}
	defer pool.Close()
	_, err = pool.Exec(ctx, outbox.Schema+inbox.Schema+`CREATE TABLE item (name TEXT PRIMARY KEY);`)
	if err != nil {
		panic(err)
	}
	return m.Run()
}

func freePort(ctx context.Context) (port uint32, err error) {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "localhost:0")
	if err != nil {
		return
	}
	_, raw, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		return
	}
	parsed, err := strconv.ParseUint(raw, 10, 16)
	if err != nil {
		return
	}
	port, err = uint32(parsed), ln.Close()
	return
}

func reset(t *testing.T) {
	t.Helper()
	_, err := pool.Exec(t.Context(), `TRUNCATE outbox, processed_events, item`)
	if err != nil {
		t.Fatal(err)
	}
}

func write(t *testing.T, keys ...string) {
	t.Helper()
	writer := outbox.NewWriter("test")
	for _, key := range keys {
		err := postgres.NewTransactor(pool).WithinTx(t.Context(), func(ctx context.Context) error {
			return writer.Write(ctx, outbox.Message{
				Topic: topic, Key: key, EventType: "test.Created", EventVersion: "1.0",
				AggregateType: "Item", AggregateID: key, OccurredAt: time.Now(), Payload: map[string]string{"name": key},
			})
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func count(t *testing.T, query string) (n int) {
	t.Helper()
	err := pool.QueryRow(t.Context(), query).Scan(&n)
	if err != nil {
		t.Fatal(err)
	}
	return
}

func start(t *testing.T, run func(ctx context.Context) error) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	stop = sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("run returned %v, want nil", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("run did not stop after cancellation")
		}
	})
	t.Cleanup(stop)
	return
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestEventAndDataShareOneTransaction(t *testing.T) {
	reset(t)
	tx := postgres.NewTransactor(pool)
	writer := outbox.NewWriter("test")
	save := func(ctx context.Context) error {
		_, err := postgres.Conn(ctx, pool).Exec(ctx, `INSERT INTO item VALUES ('a')`)
		return errors.Join(err, writer.Write(ctx, outbox.Message{Topic: topic, EventType: "test.Created"}))
	}

	failure := errors.New("later step failed")
	err := tx.WithinTx(t.Context(), func(ctx context.Context) error {
		return errors.Join(tx.WithinTx(ctx, save), failure)
	})
	if !errors.Is(err, failure) {
		t.Errorf("err = %v, want the original failure", err)
	}
	if items, events := count(t, `SELECT count(*) FROM item`), count(t, `SELECT count(*) FROM outbox`); items+events != 0 {
		t.Errorf("after rollback: %d items, %d events; want none", items, events)
	}

	err = tx.WithinTx(t.Context(), save)
	if err != nil {
		t.Fatal(err)
	}
	if items, events := count(t, `SELECT count(*) FROM item`), count(t, `SELECT count(*) FROM outbox`); items != 1 || events != 1 {
		t.Errorf("after commit: %d items, %d events; want one each", items, events)
	}

	err = writer.Write(t.Context(), outbox.Message{Topic: topic})
	if !errors.Is(err, outbox.ErrNoTransaction) {
		t.Errorf("err = %v, want ErrNoTransaction", err)
	}
}

func TestRelayRetriesInOrderAndMarksSent(t *testing.T) {
	reset(t)
	publisher := &fakePublisher{failures: 3}
	want := []string{"1", "2", "3", "4", "5"}
	write(t, want...)
	stop := start(t, outbox.NewRelay(pool, publisher, fastRelay, log).Run)

	eventually(t, "all events sent", func() bool { return count(t, `SELECT count(*) FROM outbox WHERE sent_at IS NULL`) == 0 })
	stop()
	if got := publisher.keys(); !slices.Equal(got, want) {
		t.Errorf("published %v, want %v", got, want)
	}
}

func TestOnlyOneRelayIsActive(t *testing.T) {
	reset(t)
	first, second := &fakePublisher{}, &fakePublisher{}
	stopFirst := start(t, outbox.NewRelay(pool, first, fastRelay, log).Run)
	write(t, "1")
	eventually(t, "first relay publishes", func() bool { return len(first.keys()) == 1 })

	start(t, outbox.NewRelay(pool, second, fastRelay, log).Run)
	write(t, "2", "3")
	eventually(t, "first relay keeps publishing", func() bool { return len(first.keys()) == 3 })
	if got := second.keys(); len(got) != 0 {
		t.Errorf("standby relay published %v", got)
	}

	stopFirst()
	write(t, "4")
	eventually(t, "second relay takes over", func() bool { return slices.Equal(second.keys(), []string{"4"}) })
}

func TestRelayDeletesOldSentEvents(t *testing.T) {
	reset(t)
	write(t, "old", "recent", "unsent")
	_, err := pool.Exec(t.Context(), `UPDATE outbox SET created_at = now() - interval '80 hours',
		sent_at = CASE key WHEN 'old' THEN now() - interval '73 hours' WHEN 'recent' THEN now() - interval '71 hours' END`)
	if err != nil {
		t.Fatal(err)
	}
	start(t, outbox.NewRelay(pool, &fakePublisher{}, fastRelay, log).Run)
	eventually(t, "old event deleted", func() bool { return count(t, `SELECT count(*) FROM outbox WHERE key = 'old'`) == 0 })
	if n := count(t, `SELECT count(*) FROM outbox`); n != 2 {
		t.Errorf("%d events left, want 2", n)
	}
}

func TestOldestUnsentAgeMetric(t *testing.T) {
	reset(t)
	reader := metric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(metric.NewMeterProvider(metric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })

	write(t, "1")
	_, err := pool.Exec(t.Context(), `UPDATE outbox SET created_at = now() - interval '60 seconds'`)
	if err != nil {
		t.Fatal(err)
	}
	start(t, outbox.NewRelay(pool, &fakePublisher{failures: 1 << 30}, fastRelay, log).Run)

	eventually(t, "age and errors reported", func() bool {
		var data metricdata.ResourceMetrics
		err := reader.Collect(t.Context(), &data)
		if err != nil {
			t.Fatal(err)
		}
		age, failures := 0.0, int64(0)
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				switch m.Name {
				case "outbox.oldest_unsent_age":
					age = m.Data.(metricdata.Gauge[float64]).DataPoints[0].Value
				case "outbox.publish_errors":
					failures = m.Data.(metricdata.Sum[int64]).DataPoints[0].Value
				}
			}
		}
		return age >= 60 && age < 120 && failures > 0
	})
}

func TestInboxProcessesAnEventOnce(t *testing.T) {
	reset(t)
	calls, fail := 0, true
	handler := inbox.Wrap(postgres.NewTransactor(pool), func(ctx context.Context, _ event.Envelope) error {
		calls++
		_, err := postgres.Conn(ctx, pool).Exec(ctx, `INSERT INTO item VALUES ('a')`)
		if fail {
			return errors.Join(err, errors.New("handler failed"))
		}
		return err
	})
	envelope := event.Envelope{EventID: uuid.NewString(), EventType: "test.Created"}

	err := handler(t.Context(), envelope)
	if err == nil {
		t.Error("the handler error was lost")
	}
	if n := count(t, `SELECT count(*) FROM processed_events`) + count(t, `SELECT count(*) FROM item`); n != 0 {
		t.Error("a failed event must leave nothing behind")
	}

	fail = false
	for range 3 {
		err = handler(t.Context(), envelope)
		if err != nil {
			t.Fatal(err)
		}
	}
	if calls != 2 {
		t.Errorf("handler ran %d times, want 2 (one failure, one success)", calls)
	}
}

func newCluster(t *testing.T) []string {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, topic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	return cluster.ListenAddrs()
}

func newConsumer(t *testing.T, brokers []string, handler kafka.Handler) *kafka.Consumer {
	t.Helper()
	consumer, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Config: kafka.Config{Brokers: brokers}, Group: "test", Topics: []string{topic},
		RetryMin: 10 * time.Millisecond, RetryMax: 20 * time.Millisecond,
	}, handler, log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(consumer.Close)
	return consumer
}

func TestOutboxToConsumerKeepsOrderPerKey(t *testing.T) {
	reset(t)
	brokers := newCluster(t)
	producer, err := kafka.NewProducer(kafka.Config{Brokers: brokers})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)

	const perKey = 20
	for i := range perKey {
		for _, key := range []string{"a", "b", "c"} {
			err := postgres.NewTransactor(pool).WithinTx(t.Context(), func(ctx context.Context) error {
				return outbox.NewWriter("test").Write(ctx, outbox.Message{
					Topic: topic, Key: key, EventType: "test.Created", AggregateID: key, Payload: strconv.Itoa(i),
				})
			})
			if err != nil {
				t.Fatal(err)
			}
		}
	}

	var mu sync.Mutex
	got, total := map[string][]string{}, 0
	consumer := newConsumer(t, brokers, inbox.Wrap(postgres.NewTransactor(pool), func(_ context.Context, e event.Envelope) error {
		mu.Lock()
		defer mu.Unlock()
		got[e.AggregateID] = append(got[e.AggregateID], string(e.Payload))
		total++
		return nil
	}))
	start(t, consumer.Run)
	start(t, outbox.NewRelay(pool, producer, fastRelay, log).Run)

	eventually(t, "all events consumed", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return total == 3*perKey
	})
	mu.Lock()
	defer mu.Unlock()
	for key, payloads := range got {
		for i, payload := range payloads {
			if payload != fmt.Sprintf("%q", strconv.Itoa(i)) {
				t.Fatalf("key %s: position %d holds %s", key, i, payload)
			}
		}
	}
}

func TestConsumerRetriesAndSkips(t *testing.T) {
	brokers := newCluster(t)
	producer, err := kafka.NewProducer(kafka.Config{Brokers: brokers})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(producer.Close)
	send := func(value string) {
		err := producer.Publish(t.Context(), []kafka.Record{{Topic: topic, Key: "same", Value: []byte(value)}})
		if err != nil {
			t.Fatal(err)
		}
	}
	envelope := func(eventType string) string {
		return fmt.Sprintf(`{"event_id":%q,"event_type":%q}`, uuid.NewString(), eventType)
	}

	var mu sync.Mutex
	var seen []string
	handler := func(_ context.Context, e event.Envelope) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, e.EventType)
		switch {
		case e.EventType == "rejected":
			return apperror.New(apperror.KindInvalid, "ERR-X-001", "02")
		case e.EventType == "flaky" && len(seen) == 2:
			return errors.New("database down")
		case e.EventType == "flaky" && len(seen) == 3:
			panic("boom")
		}
		return nil
	}
	seenEvents := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seen)
	}

	send("not json")
	send(`{"event_id":"not-a-uuid","event_type":"x"}`)
	send(envelope("rejected"))
	send(envelope("flaky"))
	send(envelope("last"))
	consumer := newConsumer(t, brokers, handler)
	stop := start(t, consumer.Run)
	want := []string{"rejected", "flaky", "flaky", "flaky", "last"}
	eventually(t, "last event handled", func() bool { return len(seenEvents()) == len(want) })
	if got := seenEvents(); !slices.Equal(got, want) {
		t.Errorf("handled %v, want %v", got, want)
	}
	stop()
	consumer.Close()

	send(envelope("after restart"))
	start(t, newConsumer(t, brokers, handler).Run)
	want = append(want, "after restart")
	eventually(t, "event after restart", func() bool { return len(seenEvents()) >= len(want) })
	if got := seenEvents(); !slices.Equal(got, want) {
		t.Errorf("handled %v, want %v: committed events must not be redelivered", got, want)
	}
}
