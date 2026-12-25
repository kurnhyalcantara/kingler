package kafka

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/kurnhyalcantara/kingler/internal/backoff"
	"github.com/kurnhyalcantara/kingler/pkg/apperror"
	"github.com/kurnhyalcantara/kingler/pkg/event"
)

type (
	// Handler dicoba ulang untuk error sistem. Error bisnis dicatat lalu event-nya dilewati.
	Handler func(ctx context.Context, envelope event.Envelope) error

	ConsumerConfig struct {
		Config
		Group      string
		Topics     []string
		MaxRecords int
		RetryMin   time.Duration
		RetryMax   time.Duration
	}

	Consumer struct {
		client  *kgo.Client
		cfg     ConsumerConfig
		handler Handler
		log     *slog.Logger
	}
)

func (c *ConsumerConfig) applyDefaults() {
	c.MaxRecords = cmp.Or(c.MaxRecords, 100)
	c.RetryMin = cmp.Or(c.RetryMin, time.Second)
	c.RetryMax = cmp.Or(c.RetryMax, 30*time.Second)
}

func NewConsumer(cfg ConsumerConfig, handler Handler, log *slog.Logger) (consumer *Consumer, err error) {
	cfg.applyDefaults()
	if cfg.Group == "" || len(cfg.Topics) == 0 {
		err = errors.New("kafka: consumer group and topics are required")
		return
	}
	client, err := newClient(cfg.Config,
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topics...),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		return
	}
	consumer = &Consumer{client: client, cfg: cfg, handler: handler, log: log}
	return
}

// Run memproses antarpartisi bersamaan, dan record di dalam satu partisi secara berurutan.
func (c *Consumer) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		fetches := c.client.PollRecords(ctx, c.cfg.MaxRecords)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			break
		}
		failed := false
		fetches.EachError(func(topic string, partition int32, err error) {
			failed = true
			c.log.ErrorContext(ctx, "kafka fetch failed", "topic", topic, "partition", partition, "error", err)
		})

		var wg sync.WaitGroup
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			wg.Go(func() { c.processPartition(ctx, p.Records) })
		})
		wg.Wait()
		c.client.AllowRebalance()
		if failed {
			backoff.Sleep(ctx, c.cfg.RetryMin)
		}
	}
	return nil
}

func (c *Consumer) Close() { c.client.CloseAllowingRebalance() }

func (c *Consumer) processPartition(ctx context.Context, records []*kgo.Record) {
	var last *kgo.Record
	for _, rec := range records {
		if !c.process(ctx, rec) {
			break
		}
		last = rec
	}
	if last == nil {
		return
	}

	// Record yang selesai tetap di-commit saat service sedang berhenti.
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	err := c.client.CommitRecords(commitCtx, last)
	if err != nil {
		c.log.ErrorContext(ctx, "kafka commit failed", "topic", last.Topic, "partition", last.Partition, "error", err)
	}
}

// process mengembalikan false hanya bila ctx dibatalkan sebelum event selesai.
func (c *Consumer) process(ctx context.Context, rec *kgo.Record) bool {
	headers := propagation.MapCarrier{}
	for _, header := range rec.Headers {
		headers[header.Key] = string(header.Value)
	}
	ctx = otel.GetTextMapPropagator().Extract(ctx, headers)
	ctx, span := otel.Tracer("github.com/kurnhyalcantara/kingler/pkg/platform/kafka").
		Start(ctx, "consume "+rec.Topic, trace.WithSpanKind(trace.SpanKindConsumer))
	defer span.End()
	log := c.log.With("topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset)

	envelope, err := event.Decode(rec.Value)
	if err != nil {
		span.SetStatus(codes.Error, "invalid envelope")
		log.ErrorContext(ctx, "event skipped: invalid envelope", "error", err)
		return true
	}
	log = log.With("event_id", envelope.EventID, "event_type", envelope.EventType)

	retry := backoff.Backoff{Min: c.cfg.RetryMin, Max: c.cfg.RetryMax}
	for {
		err = c.handle(ctx, envelope)
		if err == nil {
			return true
		}
		kind := apperror.From(err).Kind
		if kind != apperror.KindInternal && kind != apperror.KindRateLimited {
			span.SetStatus(codes.Error, "rejected")
			log.ErrorContext(ctx, "event skipped: rejected by the handler", "error", err)
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		log.WarnContext(ctx, "event failed, retrying", "error", err)
		if !retry.Wait(ctx) {
			return false
		}
	}
}

func (c *Consumer) handle(ctx context.Context, envelope event.Envelope) (err error) {
	defer func() {
		v := recover()
		if v != nil {
			err = fmt.Errorf("panic: %v\n%s", v, debug.Stack())
		}
	}()
	return c.handler(ctx, envelope)
}
