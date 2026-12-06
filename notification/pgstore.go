// Author: kevingeorge
package notification

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PGStore struct {
	pool *pgxpool.Pool
}

func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

func (p *PGStore) Save(ctx context.Context, r Record) (Record, error) {
	if r.ID == "" {
		r.ID = newID()
	}
	payload := r.Payload
	if len(payload) == 0 || !json.Valid(payload) {
		payload = json.RawMessage(`{}`)
	}
	err := p.pool.QueryRow(ctx, `
		INSERT INTO notifications (id, event_id, order_id, event_type, channel, recipient, payload, status, last_error, sent_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (event_id) DO UPDATE SET
			status     = EXCLUDED.status,
			last_error = EXCLUDED.last_error,
			sent_at    = EXCLUDED.sent_at
		RETURNING id, created_at`,
		r.ID, r.EventID, r.OrderID, r.EventType, string(r.Channel), r.Recipient, payload, string(r.Status), r.LastError, r.SentAt,
	).Scan(&r.ID, &r.CreatedAt)
	return r, err
}

func (p *PGStore) List(ctx context.Context, limit int) ([]Record, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id, event_id, order_id, event_type, channel, recipient, payload, status, last_error, created_at, sent_at
		FROM notifications
		ORDER BY created_at DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Record
	for rows.Next() {
		var r Record
		if err := rows.Scan(&r.ID, &r.EventID, &r.OrderID, &r.EventType, &r.Channel, &r.Recipient,
			&r.Payload, &r.Status, &r.LastError, &r.CreatedAt, &r.SentAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
