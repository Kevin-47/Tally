// Author: kevingeorge
package gateway

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/mkmbhs/ledger/internal/steadyflow"
)

func TestGateway_AuthCorrelationIdempotencyAndRateLimit(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Correlation-ID") == "" {
			t.Error("expected X-Correlation-ID forwarded to upstream")
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer upstream.Close()

	u, _ := url.Parse(upstream.URL)
	gw := NewHandler(Config{
		Upstream:           u,
		APIKeys:            []string{"secret-key"},
		Limiter:            steadyflow.NewLimiter(nil),
		RequireIdempotency: true,
		WriteRule: steadyflow.Rule{
			Algorithm: steadyflow.SlidingWindow,
			Capacity:  3,
			Window:    time.Minute,
		},
	})

	// 1) Missing API key -> 401
	req := httptest.NewRequest(http.MethodPost, "/v1/orders", bytes.NewBufferString(`{"idempotency_key":"k1"}`))
	rec := httptest.NewRecorder()
	gw.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}
	if rec.Header().Get("X-Correlation-ID") == "" {
		t.Fatal("expected X-Correlation-ID on response")
	}

	// 2) Valid API key, missing idempotency key -> 400
	req = httptest.NewRequest(http.MethodPost, "/v1/orders", bytes.NewBufferString(`{"amount":100}`))
	req.Header.Set("X-API-Key", "secret-key")
	rec = httptest.NewRecorder()
	gw.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing idempotency key, got %d", rec.Code)
	}

	// 3) Valid requests up to SteadyFlow limit (2) -> 201, 3rd -> 429
	for i := 1; i <= 2; i++ {
		req = httptest.NewRequest(http.MethodPost, "/v1/orders", bytes.NewBufferString(`{"idempotency_key":"ok"}`))
		req.Header.Set("X-API-Key", "secret-key")
		rec = httptest.NewRecorder()
		gw.ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("request %d: expected 201, got %d", i, rec.Code)
		}
	}
	req = httptest.NewRequest(http.MethodPost, "/v1/orders", bytes.NewBufferString(`{"idempotency_key":"ok-3"}`))
	req.Header.Set("X-API-Key", "secret-key")
	rec = httptest.NewRecorder()
	gw.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 on 3rd request, got %d", rec.Code)
	}
}
