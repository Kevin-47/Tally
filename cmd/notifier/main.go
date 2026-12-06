// Author: kevingeorge
//
// Command notifier consumes order lifecycle events from Kafka using the
// idempotent consumer.Processor (processed_events + exponential backoff + DLQ)
// and dispatches webhook/email/SMS notifications.
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"github.com/mkmbhs/ledger/internal/consumer"
	"github.com/mkmbhs/ledger/internal/metrics"
	"github.com/mkmbhs/ledger/notification"
)

func main() {
	if err := run(); err != nil {
		log.Fatalf("notifier: %v", err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	brokers := strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ",")
	topic := env("KAFKA_TOPIC", "ledger.transfers")
	dlqTopic := env("DLQ_TOPIC", topic+".dlq")
	group := env("NOTIFIER_GROUP", "payments-notifier")
	dsn := os.Getenv("DATABASE_URL")
	webhookURL := os.Getenv("WEBHOOK_URL")
	webhookSecret := os.Getenv("WEBHOOK_SECRET")

	var cStore consumer.Store = consumer.NewMemStore()
	var nStore notification.Store = notification.NewMemStore()
	if dsn != "" {
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return err
		}
		defer pool.Close()
		cStore = consumer.NewPGStore(pool)
		nStore = notification.NewPGStore(pool)
		log.Println("notifier connected to Postgres")
	}

	var disp notification.Dispatcher = notification.LogDispatcher{}
	channel := notification.ChannelEmail
	recipient := env("NOTIFY_RECIPIENT", "customer@payments-platform-core.local")
	if webhookURL != "" {
		disp = &notification.WebhookDispatcher{URL: webhookURL, Secret: webhookSecret}
		channel = notification.ChannelWebhook
		recipient = webhookURL
	}
	notifySvc := notification.New(nStore, disp, channel, recipient)

	dlqPub := consumer.NewKafkaDLQPublisher(brokers, dlqTopic)
	defer func() { _ = dlqPub.Close() }()

	proc := consumer.NewProcessor(
		cStore,
		func(ctx context.Context, m consumer.Message) error {
			switch m.EventType {
			case "order.confirmed", "order.rejected", "order.payment_failed", "order.cancelled":
				_, err := notifySvc.Notify(ctx, m.EventID, m.AggregateID, m.EventType, m.Payload)
				if err != nil {
					metrics.RecordNotification(string(channel), "failed")
					return err
				}
				metrics.RecordNotification(string(channel), "sent")
				return nil
			default:
				return nil
			}
		},
		consumer.WithDLQPublisher(dlqPub),
		consumer.WithObserver(func(st consumer.ProcessStatus) {
			metrics.RecordConsumerEvent(string(st))
		}),
	)

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers,
		Topic:   topic,
		GroupID: group,
	})
	defer func() { _ = reader.Close() }()

	log.Printf("notifier listening on topic %q (group=%s channel=%s)", topic, group, channel)
	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("read error: %v", err)
			continue
		}
		_, _ = proc.Process(ctx, consumer.Message{
			EventID:       header(msg.Headers, "event_id"),
			ConsumerGroup: group,
			Topic:         topic,
			EventType:     header(msg.Headers, "event_type"),
			AggregateID:   string(msg.Key),
			Payload:       msg.Value,
		})
	}
}

func header(headers []kafka.Header, key string) string {
	for _, h := range headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
