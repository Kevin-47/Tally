// Author: kevingeorge
package steadyflow

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestMemLimiter_TokenBucketRefill(t *testing.T) {
	lim := NewLimiter(nil)
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	lim.SetClock(func() time.Time { return now })

	rule := Rule{Algorithm: TokenBucket, Capacity: 2, RefillRate: 1}
	ctx := context.Background()

	if d, _ := lim.Allow(ctx, "c1", rule); !d.Allowed || d.Remaining != 1 {
		t.Fatalf("1st: %+v", d)
	}
	if d, _ := lim.Allow(ctx, "c1", rule); !d.Allowed || d.Remaining != 0 {
		t.Fatalf("2nd: %+v", d)
	}
	if d, _ := lim.Allow(ctx, "c1", rule); d.Allowed {
		t.Fatalf("3rd should be throttled: %+v", d)
	}

	// Advance 1s -> 1 token refilled.
	now = now.Add(time.Second)
	if d, _ := lim.Allow(ctx, "c1", rule); !d.Allowed {
		t.Fatalf("after refill should be allowed: %+v", d)
	}
}

func TestMemLimiter_SlidingAndFixedWindow(t *testing.T) {
	lim := NewLimiter(nil)
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	lim.SetClock(func() time.Time { return now })
	ctx := context.Background()

	sw := Rule{Algorithm: SlidingWindow, Capacity: 2, Window: 10 * time.Second}
	if d, _ := lim.Allow(ctx, "sw1", sw); !d.Allowed {
		t.Fatal("sw 1st should pass")
	}
	now = now.Add(5 * time.Second)
	if d, _ := lim.Allow(ctx, "sw1", sw); !d.Allowed {
		t.Fatal("sw 2nd should pass")
	}
	if d, _ := lim.Allow(ctx, "sw1", sw); d.Allowed {
		t.Fatal("sw 3rd should block")
	}
	// Advance 6s -> 1st event expires (>10s ago), 2nd remains.
	now = now.Add(6 * time.Second)
	if d, _ := lim.Allow(ctx, "sw1", sw); !d.Allowed {
		t.Fatal("sw after slide should pass")
	}

	fw := Rule{Algorithm: FixedWindow, Capacity: 1, Window: 10 * time.Second}
	if d, _ := lim.Allow(ctx, "fw1", fw); !d.Allowed {
		t.Fatal("fw 1st should pass")
	}
	if d, _ := lim.Allow(ctx, "fw1", fw); d.Allowed {
		t.Fatal("fw 2nd should block")
	}
}

func TestMiddleware_429Headers(t *testing.T) {
	lim := NewLimiter(nil)
	h := Middleware(lim, func(r *http.Request) (string, Rule) {
		return "ip:" + ClientIP(r), Rule{Algorithm: FixedWindow, Capacity: 1, Window: time.Minute}
	}, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodPost, "/v1/orders", nil)
	req.RemoteAddr = "10.0.0.5:1234"

	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, req)
	if rec1.Code != http.StatusOK || rec1.Header().Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("1st: code=%d rem=%s", rec1.Code, rec1.Header().Get("X-RateLimit-Remaining"))
	}

	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req)
	if rec2.Code != http.StatusTooManyRequests || rec2.Header().Get("Retry-After") == "" {
		t.Fatalf("2nd: code=%d retry=%s", rec2.Code, rec2.Header().Get("Retry-After"))
	}
}

func TestAdaptiveController_TightensOnFraudSpike(t *testing.T) {
	ac := NewAdaptiveController(time.Minute, 2, 0.25, 30*time.Second)
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	ac.SetClock(func() time.Time { return now })

	base := Rule{Algorithm: TokenBucket, Capacity: 20, RefillRate: 10}
	if got := ac.AdjustRule("ip:1.2.3.4", base); got.Capacity != 20 {
		t.Fatalf("expected unthrottled capacity 20, got %d", got.Capacity)
	}

	ac.RecordFraudSignal("ip:1.2.3.4")
	if ac.IsThrottled("ip:1.2.3.4") {
		t.Fatal("1 signal should not trip threshold 2")
	}
	if !ac.RecordFraudSignal("ip:1.2.3.4") {
		t.Fatal("2nd signal should trip adaptive throttle")
	}
	adj := ac.AdjustRule("ip:1.2.3.4", base)
	if adj.Capacity != 5 || adj.RefillRate != 2.5 {
		t.Fatalf("expected tightened capacity=5 refill=2.5, got %+v", adj)
	}

	now = now.Add(31 * time.Second)
	if ac.IsThrottled("ip:1.2.3.4") {
		t.Fatal("expected cooldown to expire")
	}
}
