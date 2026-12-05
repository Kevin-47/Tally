// Author: kevingeorge
package consumer

import (
	"context"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

// KafkaDLQPublisher writes dead-lettered records to a dedicated Kafka DLQ topic.
type KafkaDLQPublisher struct {
	writer *kafka.Writer
}

// NewKafkaDLQPublisher creates a KafkaDLQPublisher targeting topic (e.g. "ledger.transfers.dlq").
func NewKafkaDLQPublisher(brokers []string, topic string) *KafkaDLQPublisher {
	return &KafkaDLQPublisher{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic,
			Balancer:     &kafka.Hash{},
			RequiredAcks: kafka.RequireAll,
			WriteTimeout: 5 * time.Second,
		},
	}
}

// PublishDLQ emits rec to the Kafka DLQ topic with diagnostic headers.
func (k *KafkaDLQPublisher) PublishDLQ(ctx context.Context, rec DLQRecord) error {
	return k.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(rec.AggregateID),
		Value: rec.Payload,
		Headers: []kafka.Header{
			{Key: "dlq_id", Value: []byte(rec.ID)},
			{Key: "event_id", Value: []byte(rec.EventID)},
			{Key: "consumer_group", Value: []byte(rec.ConsumerGroup)},
			{Key: "event_type", Value: []byte(rec.EventType)},
			{Key: "error_message", Value: []byte(rec.ErrorMessage)},
			{Key: "attempts", Value: []byte(strconv.Itoa(rec.Attempts))},
		},
	})
}

// Close closes the underlying Kafka writer.
func (k *KafkaDLQPublisher) Close() error {
	return k.writer.Close()
}
