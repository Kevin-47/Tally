// Command consumer is a standalone, illustrative downstream consumer for the
// ledger's transfer events. It reads the Kafka topic the outbox relay publishes
// to (see internal/outbox) and pretty-prints one line per event, so a reviewer
// can watch the producer→broker→consumer path end to end.
//
// It pairs with the repo's `docker compose up`, which runs the producer side
// (the ledger API + the outbox relay shipping events to Kafka). Typical loop:
//
//	docker compose up -d                       # brokers + API + relay
//	go run ./cmd/consumer                       # this consumer, tailing events
//	curl -XPOST localhost:8080/transfers ...    # POST a transfer over REST
//	# → a [transfer.posted] line appears here moments later
//
// Example invocation with explicit flags:
//
//	go run ./cmd/consumer \
//	  -brokers=localhost:9092 -topic=ledger.transfers -group=ledger-example-consumer
//
// The relay delivers at-least-once, so the consumer dedupes on the event_id
// header: a redelivered event is recognized and skipped, not double-processed.
//
// It is a demo, not production: it logs and skips bad messages rather than
// dead-lettering them, keeps its dedupe set in memory, and relies on the
// consumer group to commit offsets.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"

	"github.com/mkmbhs/ledger/internal/consumer"
)

// transferEvent mirrors the JSON the producer writes as the message value. The
// relay publishes the outbox payload verbatim, and that payload is a
// ledger.Transfer marshaled with encoding/json and no struct tags — so the field
// names here must match the Go field names exactly (ID, FromAccountID, ...).
// Only the fields we print are listed; unknown fields (IdempotencyKey, Entries)
// are simply ignored by json.Unmarshal.
type transferEvent struct {
	ID            string    `json:"ID"`
	FromAccountID string    `json:"FromAccountID"`
	ToAccountID   string    `json:"ToAccountID"`
	Amount        int64     `json:"Amount"` // minor units (e.g. cents); see ledger.Money
	Currency      string    `json:"Currency"`
	Status        string    `json:"Status"`
	CreatedAt     time.Time `json:"CreatedAt"`
}

func main() {
	brokers := flag.String("brokers", "localhost:9092", "comma-separated Kafka bootstrap brokers")
	topic := flag.String("topic", "ledger.transfers", "topic to consume transfer events from")
	dlqTopic := flag.String("dlq-topic", "", "dead-letter topic (defaults to <topic>.dlq)")
	group := flag.String("group", "ledger-example-consumer", "consumer group id (commits offsets)")
	dsn := flag.String("dsn", os.Getenv("DATABASE_URL"), "optional Postgres DSN for durable processed_events & dlq_events")
	flag.Parse()

	if *dlqTopic == "" {
		*dlqTopic = *topic + ".dlq"
	}

	// Cancel the context on Ctrl-C / SIGTERM so the read loop unblocks and we can
	// close the reader cleanly. signal.NotifyContext restores default signal
	// handling on stop().
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	brokerList := strings.Split(*brokers, ",")

	var store consumer.Store = consumer.NewMemStore()
	if *dsn != "" {
		pool, err := pgxpool.New(ctx, *dsn)
		if err != nil {
			log.Fatalf("connect postgres: %v", err)
		}
		defer pool.Close()
		store = consumer.NewPGStore(pool)
		log.Printf("using durable Postgres store for processed_events & dlq_events")
	}

	dlqPub := consumer.NewKafkaDLQPublisher(brokerList, *dlqTopic)
	defer func() { _ = dlqPub.Close() }()

	proc := consumer.NewProcessor(
		store,
		func(_ context.Context, m consumer.Message) error {
			var t transferEvent
			if err := json.Unmarshal(m.Payload, &t); err != nil {
				return err
			}
			log.Printf("[%s] id=%s %d %s %s -> %s (event_id=%s)",
				m.EventType, short(t.ID), t.Amount, t.Currency,
				short(t.FromAccountID), short(t.ToAccountID), short(m.EventID))
			return nil
		},
		consumer.WithDLQPublisher(dlqPub),
	)

	// GroupID turns on consumer-group semantics: the broker assigns partitions and
	// ReadMessage auto-commits offsets, so a restart resumes where we left off.
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokerList,
		Topic:   *topic,
		GroupID: *group,
	})
	defer func() {
		if err := reader.Close(); err != nil {
			log.Printf("closing reader: %v", err)
		}
	}()

	log.Printf("consuming topic %q (dlq=%q) from %s as group %q (Ctrl-C to stop)",
		*topic, *dlqTopic, *brokers, *group)

	var consumed, duplicates, dlqCount int
	for {
		// ReadMessage blocks until a message arrives or ctx is cancelled. On
		// cancellation it returns ctx.Err(), which breaks the loop for shutdown.
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break // shutting down
			}
			// Transient read error: log and retry rather than crash the loop.
			log.Printf("read error: %v", err)
			continue
		}

		eventType := header(msg.Headers, "event_type")
		eventID := header(msg.Headers, "event_id")

		res, err := proc.Process(ctx, consumer.Message{
			EventID:       eventID,
			ConsumerGroup: *group,
			Topic:         *topic,
			EventType:     eventType,
			AggregateID:   string(msg.Key),
			Payload:       msg.Value,
		})
		if err != nil {
			log.Printf("process error (event_id=%s): %v", short(eventID), err)
			continue
		}
		switch res.Status {
		case consumer.StatusProcessed:
			consumed++
		case consumer.StatusDuplicate:
			duplicates++
			log.Printf("duplicate delivery skipped (event_id=%s)", short(eventID))
		case consumer.StatusDLQ:
			dlqCount++
			log.Printf("routed to DLQ (event_id=%s attempts=%d): %v", short(eventID), res.Attempts, res.Err)
		}
	}

	log.Printf("shutting down: consumed=%d duplicates=%d dlq=%d", consumed, duplicates, dlqCount)
}

// header returns the value of the first header with the given key, or "" if
// absent. Kafka headers are an ordered slice, not a map.
func header(headers []kafka.Header, key string) string {
	for _, h := range headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// short trims a long opaque id to its first 8 characters for readable output,
// appending an ellipsis when truncated. Empty stays empty.
func short(id string) string {
	const n = 8
	if len(id) <= n {
		return id
	}
	return id[:n] + "..."
}
