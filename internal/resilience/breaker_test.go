// Author: kevingeorge
package resilience

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCircuitBreaker_LifecycleAndFallback(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	cb := NewCircuitBreaker(Config{
		Name:             "stripe",
		FailureThreshold: 2,
		OpenTimeout:      10 * time.Second,
		HalfOpenMaxCalls: 1,
		CallTimeout:      50 * time.Millisecond,
	})
	cb.SetClock(func() time.Time { return now })

	ctx := context.Background()
	boom := errors.New("provider 503")

	// 2 failures trip CLOSED -> OPEN.
	for i := 0; i < 2; i++ {
		if err := cb.Execute(ctx, func(context.Context) error { return boom }, nil); !errors.Is(err, boom) {
			t.Fatalf("call %d: got %v, want boom", i, err)
		}
	}
	if cb.State() != StateOpen {
		t.Fatalf("state = %s, want open", cb.State())
	}

	// Open circuit rejects immediately and triggers fallback.
	fallbackUsed := false
	err := cb.Execute(ctx, func(context.Context) error {
		t.Fatal("fn should not run when circuit is open")
		return nil
	}, func(_ context.Context, cause error) error {
		fallbackUsed = true
		if !errors.Is(cause, ErrCircuitOpen) {
			t.Fatalf("fallback cause = %v, want ErrCircuitOpen", cause)
		}
		return nil
	})
	if err != nil || !fallbackUsed {
		t.Fatalf("expected fallback to handle open circuit: err=%v used=%t", err, fallbackUsed)
	}

	// Advance past OpenTimeout -> HALF_OPEN -> success closes circuit.
	now = now.Add(11 * time.Second)
	if cb.State() != StateHalfOpen {
		t.Fatalf("state = %s, want half_open", cb.State())
	}
	if err := cb.Execute(ctx, func(context.Context) error { return nil }, nil); err != nil {
		t.Fatalf("probe failed: %v", err)
	}
	if cb.State() != StateClosed {
		t.Fatalf("state = %s, want closed after probe", cb.State())
	}
}
