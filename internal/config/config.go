package config

import (
	"log"
	"os"

	"github.com/joho/godotenv"
)

type KafkaConfig struct {
	Brokers string
	Topic   string
}

type AppConfig struct {
	Kafka KafkaConfig
}

func LoadConfig() *AppConfig {
	_ = godotenv.Load()
	brokers := os.Getenv("KAFKA_BROKERS")
	topic := os.Getenv("KAFKA_TOPIC")

	if brokers == "" || topic == "" {
		log.Fatal("Missing Kafka config")
	}

	return &AppConfig{
		Kafka: KafkaConfig{
			Brokers: brokers,
			Topic:   topic,
		},
	}
}
