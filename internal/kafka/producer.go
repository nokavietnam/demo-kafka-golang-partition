package kafka

import (
	"context"

	"github.com/segmentio/kafka-go"
)

type Producer struct {
	brokers []string
}

func NewProducer(brokers string) *Producer {
	return &Producer{brokers: []string{brokers}}
}

func (p *Producer) Send(ctx context.Context, topic string, key, value []byte) error {
	w := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  p.brokers,
		Topic:    topic,
		Balancer: &kafka.Hash{}, // ensures same key goes to same partition
	})
	defer w.Close()

	return w.WriteMessages(ctx, kafka.Message{
		Key:   key, // batchId as string
		Value: value,
	})
}
