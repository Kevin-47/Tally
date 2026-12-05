// Author: kevingeorge
//
// Package consumer provides idempotent event consumption, exponential-backoff
// retries, and Dead-Letter Queue (DLQ) persistence + replay for
// payments-platform-core's Kafka event streams.
package consumer

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DLQStatus represents the lifecycle state of a dead-lettered event.
type DLQStatus string

const (
	DLQPending   DLQStatus = "pending"
	DLQReplayed  DLQStatus = "replayed"
	DLQDiscarded DLQStatus = "discarded"
)

// ErrDLQNotFound is returned when a DLQ record ID does not exist.
var ErrDLQNotFound = errors.New("consumer: dlq record not found")

// Message is a normalized event envelope consumed from Kafka or replayed from DLQ.
type Message struct {
	EventID       string
	ConsumerGroup string
	Topic         string
	EventType     string
	AggregateID   string
	Payload       []byte
}

// DLQRecord is a persisted dead-lettered message awaiting inspection or replay.
type DLQRecord struct {
	ID            string          `json:"id"`
	ConsumerGroup string          `json:"consumer_group"`
	EventID       string          `json:"event_id"`
	Topic         string          `json:"topic"`
	EventType     string          `json:"event_type"`
	AggregateID   string          `json:"aggregate_id"`
	Payload       json.RawMessage `json:"payload"`
	ErrorMessage  string          `json:"error_message"`
	Attempts      int             `json:"attempts"`
	Status        DLQStatus       `json:"status"`
	CreatedAt     time.Time       `json:"created_at"`
	ReplayedAt    *time.Time      `json:"replayed_at,omitempty"`
}

// Store persists processed event IDs (for idempotency) and DLQ records.
type Store interface {
	HasProcessed(ctx context.Context, consumerGroup, eventID string) (bool, error)
	MarkProcessed(ctx context.Context, msg Message) error
	SaveDLQ(ctx context.Context, msg Message, errMsg string, attempts int) (DLQRecord, error)
	ListDLQ(ctx context.Context, status DLQStatus, limit int) ([]DLQRecord, error)
	GetDLQ(ctx context.Context, id string) (DLQRecord, bool, error)
	MarkDLQStatus(ctx context.Context, id string, status DLQStatus) error
}

// MemStore is an in-memory Store for unit tests and local development.
type MemStore struct {
	mu        sync.RWMutex
	processed map[string]bool
	dlq       map[string]DLQRecord
	byGroupEv map[string]string
}

// NewMemStore creates an empty in-memory consumer Store.
func NewMemStore() *MemStore {
	return &MemStore{
		processed: make(map[string]bool),
		dlq:       make(map[string]DLQRecord),
		byGroupEv: make(map[string]string),
	}
}

func keyOf(group, eventID string) string { return group + "\x00" + eventID }

func (m *MemStore) HasProcessed(_ context.Context, consumerGroup, eventID string) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.processed[keyOf(consumerGroup, eventID)], nil
}

func (m *MemStore) MarkProcessed(_ context.Context, msg Message) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.processed[keyOf(msg.ConsumerGroup, msg.EventID)] = true
	return nil
}

func (m *MemStore) SaveDLQ(_ context.Context, msg Message, errMsg string, attempts int) (DLQRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := keyOf(msg.ConsumerGroup, msg.EventID)
	id, ok := m.byGroupEv[k]
	if !ok {
		id = newID()
		m.byGroupEv[k] = id
	}
	payload := json.RawMessage(append([]byte(nil), msg.Payload...))
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	rec := DLQRecord{
		ID:            id,
		ConsumerGroup: msg.ConsumerGroup,
		EventID:       msg.EventID,
		Topic:         msg.Topic,
		EventType:     msg.EventType,
		AggregateID:   msg.AggregateID,
		Payload:       payload,
		ErrorMessage:  errMsg,
		Attempts:      attempts,
		Status:        DLQPending,
		CreatedAt:     time.Now().UTC(),
	}
	m.dlq[id] = rec
	return rec, nil
}

func (m *MemStore) ListDLQ(_ context.Context, status DLQStatus, limit int) ([]DLQRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]DLQRecord, 0, len(m.dlq))
	for _, rec := range m.dlq {
		if status != "" && rec.Status != status {
			continue
		}
		out = append(out, rec)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (m *MemStore) GetDLQ(_ context.Context, id string) (DLQRecord, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	rec, ok := m.dlq[id]
	return rec, ok, nil
}

func (m *MemStore) MarkDLQStatus(_ context.Context, id string, status DLQStatus) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.dlq[id]
	if !ok {
		return ErrDLQNotFound
	}
	rec.Status = status
	if status == DLQReplayed {
		now := time.Now().UTC()
		rec.ReplayedAt = &now
	}
	m.dlq[id] = rec
	return nil
}

// PGStore is a PostgreSQL-backed Store using processed_events and dlq_events.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore returns a PGStore backed by pool.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

func (p *PGStore) HasProcessed(ctx context.Context, consumerGroup, eventID string) (bool, error) {
	var exists bool
	err := p.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM processed_events
			WHERE consumer_group = $1 AND event_id = $2
		)`, consumerGroup, eventID).Scan(&exists)
	return exists, err
}

func (p *PGStore) MarkProcessed(ctx context.Context, msg Message) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO processed_events (consumer_group, event_id, event_type, aggregate_id)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (consumer_group, event_id) DO NOTHING`,
		msg.ConsumerGroup, msg.EventID, msg.EventType, msg.AggregateID)
	return err
}

func (p *PGStore) SaveDLQ(ctx context.Context, msg Message, errMsg string, attempts int) (DLQRecord, error) {
	payload := msg.Payload
	if len(payload) == 0 || !json.Valid(payload) {
		wrapped, _ := json.Marshal(map[string]string{"raw": string(msg.Payload)})
		payload = wrapped
	}
	var rec DLQRecord
	err := p.pool.QueryRow(ctx, `
		INSERT INTO dlq_events (id, consumer_group, event_id, topic, event_type, aggregate_id, payload, error_message, attempts, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'pending')
		ON CONFLICT (consumer_group, event_id) DO UPDATE SET
			error_message = EXCLUDED.error_message,
			attempts      = EXCLUDED.attempts,
			status        = 'pending',
			replayed_at   = NULL
		RETURNING id, consumer_group, event_id, topic, event_type, aggregate_id, payload, error_message, attempts, status, created_at, replayed_at`,
		newID(), msg.ConsumerGroup, msg.EventID, msg.Topic, msg.EventType, msg.AggregateID, payload, errMsg, attempts,
	).Scan(&rec.ID, &rec.ConsumerGroup, &rec.EventID, &rec.Topic, &rec.EventType, &rec.AggregateID,
		&rec.Payload, &rec.ErrorMessage, &rec.Attempts, &rec.Status, &rec.CreatedAt, &rec.ReplayedAt)
	return rec, err
}

func (p *PGStore) ListDLQ(ctx context.Context, status DLQStatus, limit int) ([]DLQRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	var rows pgx.Rows
	var err error
	if status != "" {
		rows, err = p.pool.Query(ctx, `
			SELECT id, consumer_group, event_id, topic, event_type, aggregate_id, payload, error_message, attempts, status, created_at, replayed_at
			FROM dlq_events
			WHERE status = $1
			ORDER BY created_at DESC
			LIMIT $2`, string(status), limit)
	} else {
		rows, err = p.pool.Query(ctx, `
			SELECT id, consumer_group, event_id, topic, event_type, aggregate_id, payload, error_message, attempts, status, created_at, replayed_at
			FROM dlq_events
			ORDER BY created_at DESC
			LIMIT $1`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []DLQRecord
	for rows.Next() {
		var rec DLQRecord
		if err := rows.Scan(&rec.ID, &rec.ConsumerGroup, &rec.EventID, &rec.Topic, &rec.EventType, &rec.AggregateID,
			&rec.Payload, &rec.ErrorMessage, &rec.Attempts, &rec.Status, &rec.CreatedAt, &rec.ReplayedAt); err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

func (p *PGStore) GetDLQ(ctx context.Context, id string) (DLQRecord, bool, error) {
	var rec DLQRecord
	err := p.pool.QueryRow(ctx, `
		SELECT id, consumer_group, event_id, topic, event_type, aggregate_id, payload, error_message, attempts, status, created_at, replayed_at
		FROM dlq_events
		WHERE id = $1`, id).Scan(
		&rec.ID, &rec.ConsumerGroup, &rec.EventID, &rec.Topic, &rec.EventType, &rec.AggregateID,
		&rec.Payload, &rec.ErrorMessage, &rec.Attempts, &rec.Status, &rec.CreatedAt, &rec.ReplayedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return DLQRecord{}, false, nil
	}
	if err != nil {
		return DLQRecord{}, false, err
	}
	return rec, true, nil
}

func (p *PGStore) MarkDLQStatus(ctx context.Context, id string, status DLQStatus) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE dlq_events
		SET status = $2,
		    replayed_at = CASE WHEN $2 = 'replayed' THEN now() ELSE replayed_at END
		WHERE id = $1`, id, string(status))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrDLQNotFound
	}
	return nil
}

func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
