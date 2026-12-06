// Author: kevingeorge
package notification

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"net/http"
	"time"
)

// Service routes domain events to a Dispatcher and persists notification records.
type Service struct {
	store      Store
	dispatcher Dispatcher
	channel    Channel
	recipient  string
}

func New(store Store, dispatcher Dispatcher, channel Channel, recipient string) *Service {
	if dispatcher == nil {
		dispatcher = LogDispatcher{}
	}
	if channel == "" {
		channel = ChannelEmail
	}
	if recipient == "" {
		recipient = "ops@payments-platform-core.local"
	}
	return &Service{
		store:      store,
		dispatcher: dispatcher,
		channel:    channel,
		recipient:  recipient,
	}
}

// Notify dispatches a notification for an event and records the outcome.
func (s *Service) Notify(ctx context.Context, eventID, orderID, eventType string, payload []byte) (Record, error) {
	rec := Record{
		EventID:   eventID,
		OrderID:   orderID,
		EventType: eventType,
		Channel:   s.channel,
		Recipient: s.recipient,
		Payload:   payload,
		Status:    StatusSent,
	}
	if err := s.dispatcher.Dispatch(ctx, rec); err != nil {
		rec.Status = StatusFailed
		rec.LastError = err.Error()
		saved, _ := s.store.Save(ctx, rec)
		return saved, err
	}
	now := time.Now().UTC()
	rec.SentAt = &now
	return s.store.Save(ctx, rec)
}

func (s *Service) List(ctx context.Context, limit int) ([]Record, error) {
	return s.store.List(ctx, limit)
}

// LogDispatcher logs notifications to stdout (used for email/SMS simulation).
type LogDispatcher struct{}

func (LogDispatcher) Dispatch(_ context.Context, r Record) error {
	log.Printf("[notify:%s] to=%s event=%s order=%s event_id=%s",
		r.Channel, r.Recipient, r.EventType, r.OrderID, r.EventID)
	return nil
}

// WebhookDispatcher sends HMAC-SHA256 signed HTTP POST webhooks.
type WebhookDispatcher struct {
	URL    string
	Secret string
	Client *http.Client
}

func (w *WebhookDispatcher) Dispatch(ctx context.Context, r Record) error {
	client := w.Client
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.URL, bytes.NewReader(r.Payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Event-ID", r.EventID)
	req.Header.Set("X-Event-Type", r.EventType)
	if w.Secret != "" {
		mac := hmac.New(sha256.New, []byte(w.Secret))
		mac.Write(r.Payload)
		req.Header.Set("X-Signature-SHA256", hex.EncodeToString(mac.Sum(nil)))
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("webhook returned status %d", resp.StatusCode)
	}
	return nil
}
