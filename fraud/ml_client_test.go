// Author: kevingeorge
package fraud

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mkmbhs/ledger/internal/resilience"
)

func TestMLSidecarClient_ScoreAndCircuitFallback(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		if calls == 1 {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"fraud_probability":0.85,"score":85,"model_version":"paysim-logreg-v1"}`))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	cb := resilience.NewCircuitBreaker(resilience.Config{
		Name:             "ml-test",
		FailureThreshold: 1,
		OpenTimeout:      time.Minute,
		HalfOpenMaxCalls: 1,
	})
	client := NewMLSidecarClient(srv.URL, cb)

	sig, ok := client.Score(context.Background(), TransactionContext{Amount: 50000})
	if !ok || sig.RuleID != "ml_sidecar" || sig.Score <= 0 {
		t.Fatalf("expected ml_sidecar signal, got ok=%t sig=%+v", ok, sig)
	}

	// Second call fails -> trips circuit & falls back cleanly (ok=false).
	_, ok = client.Score(context.Background(), TransactionContext{Amount: 50000})
	if ok || cb.State() != resilience.StateOpen {
		t.Fatalf("expected fallback and open circuit, got ok=%t state=%s", ok, cb.State())
	}
}
