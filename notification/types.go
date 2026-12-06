// Author: kevingeorge
//
// Package notification dispatches idempotent webhook, email, and SMS
// notifications in response to order saga and ledger events.
package notification

import (
	"context"
	"encoding/json"
	"time"
)

type Channel string

const (
	ChannelWebhook Channel = "webhook"
	ChannelEmail   Channel = "email"
	ChannelSMS     Channel = "sms"
)

type Status string

const (
	StatusSent   Status = "sent"
	StatusFailed Status = "failed"
)

type Record struct {
	ID        string          `json:"id"`
	EventID   string          `json:"event_id"`
	OrderID   string          `json:"order_id"`
	EventType string          `json:"event_type"`
	Channel   Channel         `json:"channel"`
	Recipient string          `json:"recipient"`
	Payload   json.RawMessage `json:"payload"`
	Status    Status          `json:"status"`
	LastError string          `json:"last_error,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
	SentAt    *time.Time      `json:"sent_at,omitempty"`
}

type Store interface {
	Save(ctx context.Context, r Record) (Record, error)
	List(ctx context.Context, limit int) ([]Record, error)
}

type Dispatcher interface {
	Dispatch(ctx context.Context, r Record) error
}
