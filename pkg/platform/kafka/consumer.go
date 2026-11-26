package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kotel"
	"go.opentelemetry.io/otel/codes"
)

// ConsumerConfig configures a consumer-group client.
type ConsumerConfig struct {
	// Kafka holds the connection settings shared with producers.
	Kafka Config
	// Group is the consumer group ID. Required.
	Group string
	// Topics to consume. Required.
	Topics []string
}

// NewConsumer creates a consumer-group client with auto-commit disabled, so
// offsets are committed only after a record was handled (see Consume). opts are
// appended after the defaults.
func NewConsumer(ctx context.Context, cfg ConsumerConfig, opts ...kgo.Opt) (*kgo.Client, error) {
	if cfg.Group == "" {
		return nil, errors.New("kafka: consumer Group is required")
	}
	if len(cfg.Topics) == 0 {
		return nil, errors.New("kafka: consumer Topics are required")
	}
	kcfg := cfg.Kafka.applyDefaults()

	base := append(kcfg.options(kotel.ConsumerGroup(cfg.Group)),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topics...),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	return newClient(ctx, append(base, opts...))
}

// Handler processes one record. ctx carries the record's trace context, so
// spans started from it join the producer's trace.
type Handler func(ctx context.Context, record *kgo.Record) error

// ConsumeConfig configures Consume.
type ConsumeConfig struct {
	// Handler processes each record. Required. It must be idempotent: delivery
	// is at-least-once (see the inbox package).
	Handler Handler
	// MaxAttempts is how many times a record is tried before giving up.
	// Defaults to 5.
	MaxAttempts int
	// Backoff is the initial delay between attempts; it doubles each retry up
	// to 5s. Defaults to 200ms.
	Backoff time.Duration
	// OnGiveUp is called when a record exhausted MaxAttempts, e.g. to publish
	// it to a dead-letter topic. Returning nil skips the record and continues.
	// When OnGiveUp is nil, or returns an error, Consume stops and returns the
	// error so the record is not silently lost.
	OnGiveUp func(ctx context.Context, record *kgo.Record, err error) error
	// Logger records handler failures. Defaults to slog.Default().
	Logger *slog.Logger
}

func (c ConsumeConfig) applyDefaults() ConsumeConfig {
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 5
	}
	if c.Backoff <= 0 {
		c.Backoff = 200 * time.Millisecond
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

const maxBackoff = 5 * time.Second

// Consume polls client (from NewConsumer) and runs cfg.Handler for every record,
// in order per partition, committing offsets only after records are handled. A
// failing record is retried in place, holding back later records of the same
// partition so per-key ordering is preserved.
//
// It blocks until ctx is cancelled (returning nil), the client is closed, or a
// record is given up on without a successful OnGiveUp. Its signature fits
// grpc.RunnerConfig.Workers via a closure.
func Consume(ctx context.Context, client *kgo.Client, cfg ConsumeConfig) error {
	cfg = cfg.applyDefaults()
	if cfg.Handler == nil {
		return errors.New("kafka: consume Handler is required")
	}
	tracer := kotel.NewTracer()
	// Polls block rebalances until AllowRebalance; release them on exit so
	// the client can leave the group when closed.
	defer client.AllowRebalance()

	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			return nil
		}
		for _, fe := range fetches.Errors() {
			if isShutdown(fe.Err) {
				return nil
			}
			cfg.Logger.Error("kafka fetch error", "topic", fe.Topic, "partition", fe.Partition, "err", fe.Err)
		}

		var stopErr error
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if stopErr != nil || len(p.Records) == 0 {
				return
			}
			var done *kgo.Record
			for _, rec := range p.Records {
				if err := handle(ctx, tracer, cfg, rec); err != nil {
					stopErr = err
					break
				}
				done = rec
			}
			if done != nil {
				commit(client, cfg.Logger, done)
			}
		})
		client.AllowRebalance()

		if stopErr != nil {
			if isShutdown(stopErr) && ctx.Err() != nil {
				return nil
			}
			return stopErr
		}
	}
}

// handle runs the handler with retries; it returns an error only when the
// consumer must stop.
func handle(ctx context.Context, tracer *kotel.Tracer, cfg ConsumeConfig, rec *kgo.Record) error {
	if rec.Context == nil {
		rec.Context = ctx
	}
	pctx, span := tracer.WithProcessSpan(rec)
	defer span.End()

	backoff := cfg.Backoff
	var err error
	for attempt := 1; attempt <= cfg.MaxAttempts; attempt++ {
		if err = cfg.Handler(pctx, rec); err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		cfg.Logger.Warn("kafka handler failed",
			"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset,
			"attempt", attempt, "err", err)
		if attempt == cfg.MaxAttempts {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}

	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
	if cfg.OnGiveUp == nil {
		return fmt.Errorf("kafka: giving up on %s[%d]@%d: %w", rec.Topic, rec.Partition, rec.Offset, err)
	}
	if gerr := cfg.OnGiveUp(pctx, rec, err); gerr != nil {
		return fmt.Errorf("kafka: give-up hook for %s[%d]@%d: %w", rec.Topic, rec.Partition, rec.Offset, gerr)
	}
	return nil
}

// commit commits through rec with its own short timeout, so records already
// handled are still committed while ctx is being cancelled. A failed commit
// only means redelivery, which idempotent handlers tolerate.
func commit(client *kgo.Client, log *slog.Logger, rec *kgo.Record) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.CommitRecords(ctx, rec); err != nil {
		log.Warn("kafka commit failed", "topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "err", err)
	}
}
