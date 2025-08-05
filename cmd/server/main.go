package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/nokavietnam/demo-kafka-golang-partition/internal/config"
	"github.com/nokavietnam/demo-kafka-golang-partition/internal/kafka"
	"github.com/nokavietnam/demo-kafka-golang-partition/internal/model"
)

func getTargetTopic(eventType string, hvt int) string {
	switch eventType {
	case "A":
		if hvt == 1 {
			return "topic_a1"
		}
		return "topic_a0"
	case "B":
		if hvt == 1 {
			return "topic_b1"
		}
		return "topic_b0"
	case "C":
		if hvt == 1 {
			return "topic_c1"
		}
		return "topic_c0"
	default:
		return ""
	}
}

func main() {
	cfg := config.LoadConfig()
	groupID := os.Getenv("KAFKA_GROUP_ID")
	if groupID == "" {
		groupID = "event-consumer-group"
	}

	sourceTopic := "demo" // Change if your source topic name differs
	consumer := kafka.NewConsumer(cfg.Kafka.Brokers, sourceTopic, groupID)
	producer := kafka.NewProducer(cfg.Kafka.Brokers)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Graceful shutdown
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		<-sigCh
		log.Println("Shutting down consumer...")
		cancel()
	}()

	log.Println("Starting Kafka event router consumer...")

	consumer.Consume(ctx, func(evt model.MyEvent) {
		// Decide target topic
		topic := getTargetTopic(evt.EventType, evt.Hvt)
		if topic == "" {
			log.Printf("Unknown event_type/hvt combination: %+v", evt)
			return
		}

		// Marshal message back to JSON
		payload, err := json.Marshal(evt)
		if err != nil {
			log.Println("JSON marshal error:", err)
			return
		}

		// Use batchId as partition key (convert to string)
		key := []byte(strconv.Itoa(evt.BatchID))

		sendCtx, cancelSend := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelSend()
		err = producer.Send(sendCtx, topic, key, payload)
		if err != nil {
			log.Printf("Failed to send to topic %s: %v", topic, err)
		} else {
			log.Printf("Routed event (batchId=%d) to topic %s", evt.BatchID, topic)
		}
	})
}
