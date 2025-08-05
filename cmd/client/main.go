package main

import (
	"context"
	"encoding/json"
	"log"
	"math/rand"
	"strconv"
	"time"

	"github.com/nokavietnam/demo-kafka-golang-partition/internal/config"
	"github.com/nokavietnam/demo-kafka-golang-partition/internal/kafka"
	"github.com/nokavietnam/demo-kafka-golang-partition/internal/model"
)

func randomEvent() model.MyEvent {
	eventTypes := []string{"A", "B", "C"}
	return model.MyEvent{
		EventType: eventTypes[rand.Intn(len(eventTypes))],
		Hvt:       rand.Intn(2),     // 0 or 1
		BatchID:   rand.Intn(3) + 1, // 1 to 3 (adjust as needed)
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())

	cfg := config.LoadConfig()
	producer := kafka.NewProducer(cfg.Kafka.Brokers)
	defer func() {
		// No need to close since writer is per-message, but add if pooling writers
	}()

	for i := 0; i < 100; i++ {
		evt := randomEvent()
		payload, err := json.Marshal(evt)
		if err != nil {
			log.Println("Marshal error:", err)
			continue
		}
		// Use batchId as partition key (to test partitioning)
		key := []byte(strconv.Itoa(evt.BatchID))

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err = producer.Send(ctx, "demo", key, payload)
		cancel()
		if err != nil {
			log.Println("Send error:", err)
		} else {
			log.Printf("Sent event: %+v\n", evt)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
