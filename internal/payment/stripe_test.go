// Author: kevingeorge
package payment

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mkmbhs/ledger/internal/resilience"
)

func TestStripeGateway_AuthorizeCaptureAndCircuitFallback(t *testing.T) {
	calls := 0
	mockStripe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Path == "/v1/payment_intents" && calls == 1 {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"pi_123","status":"requires_capture","amount":5000,"currency":"usd"}`))
			return
		}
		if r.URL.Path == "/v1/payment_intents/pi_123/capture" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"pi_123","status":"succeeded","amount":5000,"currency":"usd"}`))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer mockStripe.Close()

	cb := resilience.NewCircuitBreaker(resilience.Config{
		Name:             "stripe-test",
		FailureThreshold: 1,
		OpenTimeout:      time.Minute,
		HalfOpenMaxCalls: 1,
	})
	gw := NewStripeGateway("sk_test_dummy", mockStripe.URL, cb)
	ctx := context.Background()

	// 1) Successful authorize + capture.
	pi, err := gw.Authorize(ctx, "k1", 5000, "USD")
	if err != nil || pi.ID != "pi_123" || pi.Fallback {
		t.Fatalf("Authorize: pi=%+v err=%v", pi, err)
	}
	capRes, err := gw.Capture(ctx, pi.ID, 5000)
	if err != nil || capRes.Status != "succeeded" {
		t.Fatalf("Capture: res=%+v err=%v", capRes, err)
	}

	// 2) Provider returns 503 -> trips breaker & triggers graceful fallback.
	fb, err := gw.Authorize(ctx, "k2", 5000, "USD")
	if err != nil || !fb.Fallback {
		t.Fatalf("expected fallback on 503, got pi=%+v err=%v", fb, err)
	}
	if cb.State() != resilience.StateOpen {
		t.Fatalf("expected circuit open, got %s", cb.State())
	}
}
