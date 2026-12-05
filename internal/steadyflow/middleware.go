// Author: kevingeorge
package steadyflow

import (
	"encoding/json"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
)

// RouteRuleFunc selects the rate-limit key and Rule for an incoming HTTP request.
type RouteRuleFunc func(r *http.Request) (key string, rule Rule)

// Middleware enforces SteadyFlow rate limits on an http.Handler, emitting
// standard X-RateLimit-* and Retry-After headers.
func Middleware(limiter Limiter, selectRule RouteRuleFunc, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, rule := selectRule(r)
		dec, err := limiter.Allow(r.Context(), key, rule)
		if err != nil {
			// Fail-open if limiter itself errors unexpectedly, rather than taking down traffic.
			next.ServeHTTP(w, r)
			return
		}

		w.Header().Set("X-RateLimit-Limit", strconv.FormatInt(dec.Limit, 10))
		w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(dec.Remaining, 10))
		w.Header().Set("X-RateLimit-Backend", dec.Backend)
		if !dec.ResetAt.IsZero() {
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(dec.ResetAt.Unix(), 10))
		}

		if !dec.Allowed {
			retrySec := int(math.Ceil(dec.RetryAfter.Seconds()))
			if retrySec < 1 {
				retrySec = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(retrySec))
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error":               "rate limit exceeded",
				"code":                "rate_limit_exceeded",
				"retry_after_seconds": retrySec,
			})
			return
		}

		next.ServeHTTP(w, r)
	})
}

// ClientIP extracts the client IP from X-Forwarded-For or RemoteAddr.
func ClientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		if first, _, _ := strings.Cut(xff, ","); strings.TrimSpace(first) != "" {
			return strings.TrimSpace(first)
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil && host != "" {
		return host
	}
	return r.RemoteAddr
}
