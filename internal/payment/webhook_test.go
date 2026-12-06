// Author: kevingeorge
package payment

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWebhookProcessor_VerifyAndIdempotency(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	proc := NewWebhookProcessor("whsec_secret")
	proc.SetClock(func() time.Time { return now })

	payload := []byte(`{"id":"evt_1","type":"payment_intent.succeeded","data":{}}`)
	sig := SignStripePayload(payload, "whsec_secret", now)

	// Invalid signature rejected.
	if _, err := proc.Process(context.Background(), payload, "t=1,v1=deadbeef"); !errors.Is(err, ErrInvalidWebhookSignature) && !errors.Is(err, ErrWebhookExpired) {
		t.Fatalf("expected signature/expiry error, got %v", err)
	}

	// Valid signature processes once, then deduplicates.
	res1, err := proc.Process(context.Background(), payload, sig)
	if err != nil || res1.Status != "processed" {
		t.Fatalf("1st Process: res=%+v err=%v", res1, err)
	}
	res2, err := proc.Process(context.Background(), payload, sig)
	if err != nil || res2.Status != "duplicate" {
		t.Fatalf("2nd Process: res=%+v err=%v", res2, err)
	}
}
