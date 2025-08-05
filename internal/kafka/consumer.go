package kafka

import (
	"context"
	"encoding/json"
	"log"

	"github.com/nokavietnam/demo-kafka-golang-partition/internal/model"
	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader *kafka.Reader
}

func NewConsumer(brokers, topic, groupID string) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{brokers},
		GroupID:  groupID,
		Topic:    topic,
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
	})
	return &Consumer{reader: r}
}

func (c *Consumer) Consume(ctx context.Context, handler func(model.MyEvent)) {
	defer c.reader.Close()
	for {
		m, err := c.reader.ReadMessage(ctx)
		if err != nil {
			log.Println("Kafka read error:", err)
			break
		}

		var evt model.MyEvent
		if err := json.Unmarshal(m.Value, &evt); err != nil {
			log.Println("JSON unmarshal error:", err)
			continue
		}

		handler(evt)
	}
}
