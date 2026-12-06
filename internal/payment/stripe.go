// Author: kevingeorge
//
// Package payment provides external payment-gateway adapters (Stripe
// PaymentIntents in test mode) wrapped in a resilience.CircuitBreaker with
// deterministic sandbox fallback.
package payment

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mkmbhs/ledger/internal/resilience"
)

// Gateway abstracts external card authorization, capture, and void operations.
type Gateway interface {
	Authorize(ctx context.Context, idempotencyKey string, amount int64, currency string) (ProviderIntent, error)
	Capture(ctx context.Context, intentID string, amount int64) (ProviderIntent, error)
	Void(ctx context.Context, intentID string) (ProviderIntent, error)
}

// ProviderIntent represents an external payment authorization/capture record.
type ProviderIntent struct {
	ID       string `json:"id"`
	Status   string `json:"status"`
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
	Fallback bool   `json:"fallback,omitempty"`
}

// StripeGateway calls Stripe's PaymentIntents REST API guarded by a
// CircuitBreaker. When SecretKey is empty, it operates in local sandbox mode.
type StripeGateway struct {
	secretKey string
	baseURL   string
	client    *http.Client
	breaker   *resilience.CircuitBreaker
}

// NewStripeGateway constructs a StripeGateway. If baseURL is empty,
// https://api.stripe.com is used.
func NewStripeGateway(secretKey, baseURL string, breaker *resilience.CircuitBreaker) *StripeGateway {
	if baseURL == "" {
		baseURL = "https://api.stripe.com"
	}
	if breaker == nil {
		breaker = resilience.NewCircuitBreaker(resilience.DefaultConfig("stripe"))
	}
	return &StripeGateway{
		secretKey: strings.TrimSpace(secretKey),
		baseURL:   strings.TrimRight(baseURL, "/"),
		client:    &http.Client{Timeout: 5 * time.Second},
		breaker:   breaker,
	}
}

func (s *StripeGateway) Authorize(ctx context.Context, idempotencyKey string, amount int64, currency string) (ProviderIntent, error) {
	if s.secretKey == "" {
		return ProviderIntent{
			ID:       "pi_sandbox_" + idempotencyKey,
			Status:   "requires_capture",
			Amount:   amount,
			Currency: strings.ToLower(currency),
			Fallback: true,
		}, nil
	}

	var out ProviderIntent
	err := s.breaker.Execute(ctx, func(bctx context.Context) error {
		form := url.Values{}
		form.Set("amount", strconv.FormatInt(amount, 10))
		form.Set("currency", strings.ToLower(currency))
		form.Set("capture_method", "manual")
		form.Set("confirm", "true")
		form.Set("payment_method", "pm_card_visa")
		form.Set("automatic_payment_methods[enabled]", "true")
		form.Set("automatic_payment_methods[allow_redirects]", "never")
		res, err := s.postForm(bctx, "/v1/payment_intents", idempotencyKey, form)
		if err != nil {
			return err
		}
		out = res
		return nil
	}, func(_ context.Context, _ error) error {
		// Graceful fallback to internal ledger-only authorization when Stripe is unreachable.
		out = ProviderIntent{
			ID:       "pi_fallback_" + idempotencyKey,
			Status:   "requires_capture",
			Amount:   amount,
			Currency: strings.ToLower(currency),
			Fallback: true,
		}
		return nil
	})
	return out, err
}

func (s *StripeGateway) Capture(ctx context.Context, intentID string, amount int64) (ProviderIntent, error) {
	if s.secretKey == "" || strings.HasPrefix(intentID, "pi_sandbox_") || strings.HasPrefix(intentID, "pi_fallback_") {
		return ProviderIntent{ID: intentID, Status: "succeeded", Amount: amount, Fallback: true}, nil
	}
	var out ProviderIntent
	err := s.breaker.Execute(ctx, func(bctx context.Context) error {
		form := url.Values{}
		if amount > 0 {
			form.Set("amount_to_capture", strconv.FormatInt(amount, 10))
		}
		res, err := s.postForm(bctx, "/v1/payment_intents/"+url.PathEscape(intentID)+"/capture", "", form)
		if err != nil {
			return err
		}
		out = res
		return nil
	}, func(_ context.Context, _ error) error {
		out = ProviderIntent{ID: intentID, Status: "succeeded", Amount: amount, Fallback: true}
		return nil
	})
	return out, err
}

func (s *StripeGateway) Void(ctx context.Context, intentID string) (ProviderIntent, error) {
	if s.secretKey == "" || strings.HasPrefix(intentID, "pi_sandbox_") || strings.HasPrefix(intentID, "pi_fallback_") {
		return ProviderIntent{ID: intentID, Status: "canceled", Fallback: true}, nil
	}
	var out ProviderIntent
	err := s.breaker.Execute(ctx, func(bctx context.Context) error {
		res, err := s.postForm(bctx, "/v1/payment_intents/"+url.PathEscape(intentID)+"/cancel", "", url.Values{})
		if err != nil {
			return err
		}
		out = res
		return nil
	}, func(_ context.Context, _ error) error {
		out = ProviderIntent{ID: intentID, Status: "canceled", Fallback: true}
		return nil
	})
	return out, err
}

func (s *StripeGateway) postForm(ctx context.Context, path, idempotencyKey string, form url.Values) (ProviderIntent, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.baseURL+path, strings.NewReader(form.Encode()))
	if err != nil {
		return ProviderIntent{}, err
	}
	req.SetBasicAuth(s.secretKey, "")
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return ProviderIntent{}, err
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		return ProviderIntent{}, fmt.Errorf("stripe HTTP %d: %s", resp.StatusCode, string(raw))
	}
	var pi ProviderIntent
	if err := json.Unmarshal(raw, &pi); err != nil {
		return ProviderIntent{}, err
	}
	return pi, nil
}
