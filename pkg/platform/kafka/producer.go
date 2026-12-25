// Package kafka memuat producer dan consumer Kafka.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const deliveryTimeout = 30 * time.Second

type (
	Config struct {
		Brokers  []string
		ClientID string
	}

	Record struct {
		Topic   string
		Key     string
		Value   []byte
		Headers map[string]string
	}

	Producer struct {
		client *kgo.Client
	}
)

// NewProducer tidak menghubungi broker, sehingga service tetap bisa start saat Kafka mati.
func NewProducer(cfg Config) (producer *Producer, err error) {
	client, err := newClient(cfg, kgo.RecordDeliveryTimeout(deliveryTimeout))
	if err != nil {
		return
	}
	producer = &Producer{client: client}
	return
}

// Publish selesai setelah seluruh record di-acknowledge semua replika.
func (p *Producer) Publish(ctx context.Context, records []Record) error {
	batch := make([]*kgo.Record, len(records))
	for i, rec := range records {
		batch[i] = &kgo.Record{Topic: rec.Topic, Value: rec.Value}
		if rec.Key != "" {
			batch[i].Key = []byte(rec.Key)
		}
		for key, value := range rec.Headers {
			batch[i].Headers = append(batch[i].Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
		}
	}
	err := p.client.ProduceSync(ctx, batch...).FirstErr()
	if err != nil {
		return fmt.Errorf("kafka: publish: %w", err)
	}
	return nil
}

func (p *Producer) Close() { p.client.Close() }

func newClient(cfg Config, opts ...kgo.Opt) (client *kgo.Client, err error) {
	if len(cfg.Brokers) == 0 {
		err = errors.New("kafka: brokers are required")
		return
	}
	opts = append(opts, kgo.SeedBrokers(cfg.Brokers...), kgo.ClientID(cfg.ClientID))
	client, err = kgo.NewClient(opts...)
	if err != nil {
		err = fmt.Errorf("kafka: %w", err)
	}
	return
}
