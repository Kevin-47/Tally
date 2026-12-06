// Author: kevingeorge
package fraud

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/mkmbhs/ledger/internal/resilience"
)

// MLSidecarClient calls the Python FastAPI/ONNX fraud scoring sidecar behind
// a resilience.CircuitBreaker, falling back cleanly to the Go rule engine if
// the sidecar is slow or unavailable.
type MLSidecarClient struct {
	baseURL string
	client  *http.Client
	breaker *resilience.CircuitBreaker
}

// NewMLSidecarClient creates an MLSidecarClient targeting baseURL.
func NewMLSidecarClient(baseURL string, breaker *resilience.CircuitBreaker) *MLSidecarClient {
	if breaker == nil {
		cfg := resilience.DefaultConfig("fraud-ml-sidecar")
		cfg.CallTimeout = 200 * time.Millisecond
		breaker = resilience.NewCircuitBreaker(cfg)
	}
	return &MLSidecarClient{
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  &http.Client{Timeout: 500 * time.Millisecond},
		breaker: breaker,
	}
}

// Score calls POST /score on the ML sidecar and returns an optional Signal.
// On timeout or open circuit, it returns (Signal{}, false) so the Go rule
// engine handles the decision without blocking payments.
func (m *MLSidecarClient) Score(ctx context.Context, tx TransactionContext) (Signal, bool) {
	if m == nil || m.baseURL == "" {
		return Signal{}, false
	}

	payload, err := json.Marshal(map[string]any{
		"operation":        string(tx.Operation),
		"amount":           tx.Amount,
		"from_balance":     tx.FromBalance,
		"from_available":   tx.FromAvailable,
		"to_balance":       tx.ToBalance,
		"to_balance_known": tx.ToBalanceKnown,
		"payment_method":   tx.PaymentMethod,
		"category":         tx.Category,
		"country":          tx.Country,
		"account_country":  tx.AccountCountry,
	})
	if err != nil {
		return Signal{}, false
	}

	var respBody struct {
		FraudProbability float64 `json:"fraud_probability"`
		Score            int     `json:"score"`
		ModelVersion     string  `json:"model_version"`
	}
	var gotScore bool

	_ = m.breaker.Execute(ctx, func(bctx context.Context) error {
		req, err := http.NewRequestWithContext(bctx, http.MethodPost, m.baseURL+"/score", bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := m.client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			return fmt.Errorf("ml sidecar HTTP %d", resp.StatusCode)
		}
		if err := json.NewDecoder(resp.Body).Decode(&respBody); err != nil {
			return err
		}
		gotScore = true
		return nil
	}, func(_ context.Context, _ error) error {
		return nil // fallback to Go rules
	})

	if !gotScore || respBody.Score < 50 {
		return Signal{}, false
	}
	// Contribute up to 30 points when ML probability >= 0.50.
	contrib := int(respBody.FraudProbability * 30)
	if contrib < 10 {
		contrib = 10
	}
	return Signal{
		RuleID:      "ml_sidecar",
		Description: fmt.Sprintf("ML model %s scored p=%.2f", respBody.ModelVersion, respBody.FraudProbability),
		Score:       contrib,
	}, true
}
