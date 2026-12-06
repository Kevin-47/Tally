// Author: kevingeorge
package payment

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	ErrInvalidWebhookSignature = errors.New("payment: invalid stripe webhook signature")
	ErrWebhookExpired          = errors.New("payment: stripe webhook timestamp outside tolerance")
)

// WebhookEvent represents a Stripe webhook payload.
type WebhookEvent struct {
	ID   string          `json:"id"`
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

// WebhookResult summarizes how a Stripe webhook was processed.
type WebhookResult struct {
	EventID   string `json:"event_id"`
	EventType string `json:"event_type"`
	Status    string `json:"status"` // processed | duplicate | ignored
}

// WebhookProcessor verifies Stripe-Signature headers, deduplicates event IDs,
// and dispatches async payment/dispute handlers.
type WebhookProcessor struct {
	secret    string
	tolerance time.Duration
	now       func() time.Time

	mu   sync.Mutex
	seen map[string]bool
}

func NewWebhookProcessor(secret string) *WebhookProcessor {
	return &WebhookProcessor{
		secret:    strings.TrimSpace(secret),
		tolerance: 5 * time.Minute,
		now:       time.Now,
		seen:      make(map[string]bool),
	}
}

func (w *WebhookProcessor) SetClock(now func() time.Time) {
	if now != nil {
		w.now = now
	}
}

// Process verifies sigHeader (when secret is configured), dedupes on event ID,
// and routes Stripe event types.
func (w *WebhookProcessor) Process(_ context.Context, payload []byte, sigHeader string) (WebhookResult, error) {
	if w.secret != "" {
		if err := VerifyStripeSignature(payload, sigHeader, w.secret, w.now(), w.tolerance); err != nil {
			return WebhookResult{}, err
		}
	}

	var ev WebhookEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		return WebhookResult{}, fmt.Errorf("payment: invalid webhook payload: %w", err)
	}
	if ev.ID == "" || ev.Type == "" {
		return WebhookResult{}, errors.New("payment: webhook id and type are required")
	}

	w.mu.Lock()
	if w.seen[ev.ID] {
		w.mu.Unlock()
		return WebhookResult{EventID: ev.ID, EventType: ev.Type, Status: "duplicate"}, nil
	}
	w.seen[ev.ID] = true
	w.mu.Unlock()

	switch ev.Type {
	case "payment_intent.succeeded", "payment_intent.payment_failed", "charge.refunded", "charge.dispute.created":
		return WebhookResult{EventID: ev.ID, EventType: ev.Type, Status: "processed"}, nil
	default:
		return WebhookResult{EventID: ev.ID, EventType: ev.Type, Status: "ignored"}, nil
	}
}

// VerifyStripeSignature validates Stripe's `t=<unix>,v1=<hex_hmac>` header.
func VerifyStripeSignature(payload []byte, header, secret string, now time.Time, tolerance time.Duration) error {
	var tsStr string
	var sigs []string
	for _, part := range strings.Split(header, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		switch k {
		case "t":
			tsStr = v
		case "v1":
			sigs = append(sigs, v)
		}
	}
	ts, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil || len(sigs) == 0 {
		return ErrInvalidWebhookSignature
	}
	if tolerance > 0 && now.Sub(time.Unix(ts, 0)).Abs() > tolerance {
		return ErrWebhookExpired
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(tsStr))
	mac.Write([]byte("."))
	mac.Write(payload)
	expected := mac.Sum(nil)

	for _, s := range sigs {
		got, err := hex.DecodeString(s)
		if err == nil && hmac.Equal(got, expected) {
			return nil
		}
	}
	return ErrInvalidWebhookSignature
}

// SignStripePayload generates a valid Stripe-Signature header (used in tests).
func SignStripePayload(payload []byte, secret string, ts time.Time) string {
	t := strconv.FormatInt(ts.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(t))
	mac.Write([]byte("."))
	mac.Write(payload)
	return fmt.Sprintf("t=%s,v1=%s", t, hex.EncodeToString(mac.Sum(nil)))
}
