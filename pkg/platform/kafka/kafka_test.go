package kafka

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const topic = "test.events"

func newCluster(t *testing.T) []string {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatalf("kfake: %v", err)
	}
	t.Cleanup(c.Close)
	return c.ListenAddrs()
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func newProducer(t *testing.T, brokers []string) *kgo.Client {
	t.Helper()
	cl, err := New(testCtx(t), Config{Brokers: brokers, ClientID: "test"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func newTestConsumer(t *testing.T, brokers []string, group string) *kgo.Client {
	t.Helper()
	cl, err := NewConsumer(testCtx(t), ConsumerConfig{
		Kafka:  Config{Brokers: brokers},
		Group:  group,
		Topics: []string{topic},
	}, kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchMaxWait(100*time.Millisecond))
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	t.Cleanup(cl.CloseAllowingRebalance)
	return cl
}

func produce(t *testing.T, cl *kgo.Client, values ...string) {
	t.Helper()
	for _, v := range values {
		if err := cl.ProduceSync(testCtx(t), &kgo.Record{Topic: topic, Key: []byte("k"), Value: []byte(v)}).FirstErr(); err != nil {
			t.Fatalf("produce: %v", err)
		}
	}
}

// collect runs Consume until want values were handled, then stops it.
func collect(t *testing.T, cl *kgo.Client, want int, cfg ConsumeConfig) ([]string, error) {
	t.Helper()
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()

	var (
		mu  sync.Mutex
		got []string
	)
	inner := cfg.Handler
	cfg.Handler = func(ctx context.Context, rec *kgo.Record) error {
		if inner != nil {
			if err := inner(ctx, rec); err != nil {
				return err
			}
		}
		mu.Lock()
		defer mu.Unlock()
		got = append(got, string(rec.Value))
		if len(got) == want {
			cancel()
		}
		return nil
	}
	err := Consume(ctx, cl, cfg)
	mu.Lock()
	defer mu.Unlock()
	return got, err
}

func TestNewFailsWithoutBroker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := New(ctx, Config{Brokers: []string{"127.0.0.1:1"}}); err == nil {
		t.Fatal("expected ping error")
	}
}

func TestConfigDefaults(t *testing.T) {
	c := Config{}.applyDefaults()
	if len(c.Brokers) != 1 || c.Brokers[0] != "localhost:9092" || c.ProduceTimeout != 10*time.Second {
		t.Fatalf("unexpected defaults: %+v", c)
	}
}

func TestNewConsumerValidation(t *testing.T) {
	if _, err := NewConsumer(context.Background(), ConsumerConfig{Topics: []string{topic}}); err == nil {
		t.Fatal("expected error without Group")
	}
	if _, err := NewConsumer(context.Background(), ConsumerConfig{Group: "g"}); err == nil {
		t.Fatal("expected error without Topics")
	}
}

func TestConsumeInOrderAndCommits(t *testing.T) {
	brokers := newCluster(t)
	prod := newProducer(t, brokers)
	produce(t, prod, "a", "b", "c")

	first := newTestConsumer(t, brokers, "g1")
	got, err := collect(t, first, 3, ConsumeConfig{})
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	first.CloseAllowingRebalance() // leave the group so the next member gets the partition
	if len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != "c" {
		t.Fatalf("got %v, want [a b c]", got)
	}

	// A new member of the same group resumes after the committed offsets.
	produce(t, prod, "d")
	got, err = collect(t, newTestConsumer(t, brokers, "g1"), 1, ConsumeConfig{})
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if len(got) != 1 || got[0] != "d" {
		t.Fatalf("got %v, want [d] (offsets not committed?)", got)
	}
}

func TestConsumeRetriesThenSucceeds(t *testing.T) {
	brokers := newCluster(t)
	produce(t, newProducer(t, brokers), "a")

	attempts := 0
	got, err := collect(t, newTestConsumer(t, brokers, "g"), 1, ConsumeConfig{
		Backoff: time.Millisecond,
		Handler: func(context.Context, *kgo.Record) error {
			attempts++
			if attempts < 3 {
				return errors.New("transient")
			}
			return nil
		},
	})
	if err != nil || len(got) != 1 || attempts != 3 {
		t.Fatalf("got %v, attempts %d, err %v", got, attempts, err)
	}
}

func TestConsumeGivesUp(t *testing.T) {
	brokers := newCluster(t)
	produce(t, newProducer(t, brokers), "bad", "good")
	fail := func(_ context.Context, rec *kgo.Record) error {
		if string(rec.Value) == "bad" {
			return errors.New("poison")
		}
		return nil
	}

	t.Run("without hook stops", func(t *testing.T) {
		_, err := collect(t, newTestConsumer(t, brokers, "g-stop"), 2, ConsumeConfig{
			Handler: fail, MaxAttempts: 2, Backoff: time.Millisecond,
		})
		if err == nil {
			t.Fatal("expected Consume to stop with an error")
		}
	})

	t.Run("hook skips record", func(t *testing.T) {
		var dead []string
		got, err := collect(t, newTestConsumer(t, brokers, "g-skip"), 1, ConsumeConfig{
			Handler: fail, MaxAttempts: 2, Backoff: time.Millisecond,
			OnGiveUp: func(_ context.Context, rec *kgo.Record, _ error) error {
				dead = append(dead, string(rec.Value))
				return nil
			},
		})
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
		if len(dead) != 1 || dead[0] != "bad" || len(got) != 1 || got[0] != "good" {
			t.Fatalf("dead %v, got %v", dead, got)
		}
	})
}

func TestConsumePropagatesTraceContext(t *testing.T) {
	prev := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTextMapPropagator(prev) })

	brokers := newCluster(t)
	prod := newProducer(t, brokers)

	traceID := trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	parent := trace.ContextWithSpanContext(testCtx(t), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8}, TraceFlags: trace.FlagsSampled,
	}))
	if err := prod.ProduceSync(parent, &kgo.Record{Topic: topic, Value: []byte("x")}).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}

	var gotTrace trace.TraceID
	_, err := collect(t, newTestConsumer(t, brokers, "g"), 1, ConsumeConfig{
		Handler: func(ctx context.Context, _ *kgo.Record) error {
			gotTrace = trace.SpanContextFromContext(ctx).TraceID()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if gotTrace != traceID {
		t.Fatalf("handler trace = %s, want %s", gotTrace, traceID)
	}
}
