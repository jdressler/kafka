package main

import (
	"context"
	"fmt"
	"log"

	"github.com/segmentio/kafka-go"
)

func main() {
	// Kafka broker address
	broker := "localhost:9092"
	topic := "test-topic"
	groupID := "go-consumer-groups"

	// Create a new reader
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{broker},
		Topic:   topic,
		GroupID: groupID,
	})

	defer reader.Close()

	fmt.Println("Listening for messages...")

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Fatalf("could not read message: %v", err)
		}
		fmt.Printf("Received: %s\n", string(msg.Value))
	}
}