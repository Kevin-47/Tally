// Author: kevingeorge
//
// Package gateway implements the edge API Gateway for payments-platform-core:
// API-key authentication, SteadyFlow distributed rate limiting, correlation ID
// propagation, and edge idempotency-key enforcement in front of the core
// HTTP service.
package gateway

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"

	"github.com/mkmbhs/ledger/internal/steadyflow"
	"github.com/mkmbhs/ledger/internal/tenant"
)

// Config configures the API Gateway handler.
type Config struct {
	Upstream           *url.URL
	APIKeys            []string // supports "key" or "key:tenant_id"
	Limiter            steadyflow.Limiter
	Adaptive           *steadyflow.AdaptiveController
	RequireIdempotency bool
	WriteRule          steadyflow.Rule
	ReadRule           steadyflow.Rule
}

// NewHandler constructs the full gateway middleware chain proxying to cfg.Upstream.
func NewHandler(cfg Config) http.Handler {
	proxy := httputil.NewSingleHostReverseProxy(cfg.Upstream)

	if cfg.Limiter == nil {
		cfg.Limiter = steadyflow.NewLimiter(nil)
	}
	if cfg.WriteRule.Capacity <= 0 {
		cfg.WriteRule = steadyflow.Rule{
			Algorithm: steadyflow.SlidingWindow,
			Capacity:  30,
			Window:    time.Minute,
		}
	}
	if cfg.ReadRule.Capacity <= 0 {
		cfg.ReadRule = steadyflow.Rule{
			Algorithm:  steadyflow.TokenBucket,
			Capacity:   120,
			RefillRate: 20,
		}
	}

	keyTenants := tenant.ParseKeyMap(cfg.APIKeys)

	var h http.Handler = proxy
	if cfg.RequireIdempotency {
		h = idempotencyMiddleware(h)
	}
	h = steadyflow.Middleware(cfg.Limiter, func(r *http.Request) (string, steadyflow.Rule) {
		client := steadyflow.ClientIP(r)
		if k := extractAPIKey(r); k != "" {
			client = "key:" + k
		}
		rule := cfg.ReadRule
		key := client + ":read"
		if isMutatingPaymentRoute(r) {
			rule = cfg.WriteRule
			key = client + ":write"
		}
		if cfg.Adaptive != nil {
			rule = cfg.Adaptive.AdjustRule(client, rule)
		}
		return key, rule
	}, h)
	if len(keyTenants) > 0 {
		h = authMiddleware(keyTenants, h)
	}
	h = correlationMiddleware(h)
	return h
}

func correlationMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cid := r.Header.Get("X-Correlation-ID")
		if cid == "" {
			cid = newCorrelationID()
		}
		r.Header.Set("X-Correlation-ID", cid)
		w.Header().Set("X-Correlation-ID", cid)
		next.ServeHTTP(w, r)
	})
}

func authMiddleware(keyTenants map[string]string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		key := extractAPIKey(r)
		tid, ok := keyTenants[key]
		if !ok {
			writeJSONError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid API key")
			return
		}
		r.Header.Set("X-Tenant-ID", tid)
		w.Header().Set("X-Tenant-ID", tid)
		next.ServeHTTP(w, r)
	})
}

func idempotencyMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !isMutatingPaymentRoute(r) {
			next.ServeHTTP(w, r)
			return
		}
		if r.Header.Get("Idempotency-Key") != "" {
			next.ServeHTTP(w, r)
			return
		}
		if r.Body == nil {
			writeJSONError(w, http.StatusBadRequest, "missing_idempotency_key", "Idempotency-Key header or idempotency_key body field is required")
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "invalid_request", err.Error())
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		var probe struct {
			IdempotencyKey string `json:"idempotency_key"`
		}
		if err := json.Unmarshal(body, &probe); err != nil || probe.IdempotencyKey == "" {
			writeJSONError(w, http.StatusBadRequest, "missing_idempotency_key", "Idempotency-Key header or idempotency_key body field is required")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func isMutatingPaymentRoute(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	switch r.URL.Path {
	case "/v1/transfers", "/v1/postings", "/v1/holds", "/v1/orders":
		return true
	default:
		return false
	}
}

func extractAPIKey(r *http.Request) string {
	if k := strings.TrimSpace(r.Header.Get("X-API-Key")); k != "" {
		return k
	}
	if auth := r.Header.Get("Authorization"); strings.HasPrefix(strings.ToLower(auth), "bearer ") {
		return strings.TrimSpace(auth[7:])
	}
	return ""
}

func writeJSONError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error": msg,
		"code":  code,
	})
}

func newCorrelationID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
