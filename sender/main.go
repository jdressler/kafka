package main

import (
	"context"
	"log"

	"github.com/segmentio/kafka-go" // Kafka client library for Go
)

func main() {
	// Create a Kafka writer (producer) with configuration
	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers:  []string{"localhost:9092"}, // Kafka broker address (local setup)
		Topic:    "test-topic",               // Topic to which messages will be sent
		Balancer: &kafka.LeastBytes{},        // Load balancing strategy (least loaded partition)
	})

	// Ensure the writer is closed when the function exits
	defer writer.Close()

	// Send a single message to Kafka
	err := writer.WriteMessages(context.Background(), // Context for cancellation and timeouts
		kafka.Message{
			Key:   []byte("user123"),                 // Optional key (used for partitioning)
			Value: []byte("Hello from local Kafka!"), // The actual message payload
		},
	)

	// Handle any errors that occur during message production
	if err != nil {
		log.Fatalf("could not write message: %v", err)
	}

	// Confirm successful delivery
	log.Println("Message sent successfully")
}
