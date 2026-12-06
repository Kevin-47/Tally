// Author: kevingeorge
//
// Package tenant provides multi-tenant context propagation and API-key-to-tenant
// RBAC mapping for the API Gateway and core services.
package tenant

import (
	"context"
	"strings"
)

type ctxKey struct{}

const DefaultTenant = "default"

// WithTenant attaches tenantID to ctx.
func WithTenant(ctx context.Context, tenantID string) context.Context {
	if tenantID == "" {
		tenantID = DefaultTenant
	}
	return context.WithValue(ctx, ctxKey{}, tenantID)
}

// FromContext returns the tenant ID from ctx, defaulting to "default".
func FromContext(ctx context.Context) string {
	if v, ok := ctx.Value(ctxKey{}).(string); ok && v != "" {
		return v
	}
	return DefaultTenant
}

// ParseKeyMap parses entries like "keyA:tenant1,keyB:tenant2" or plain "keyA"
// (which maps to "default") into a lookup map of apiKey -> tenantID.
func ParseKeyMap(items []string) map[string]string {
	out := make(map[string]string, len(items))
	for _, raw := range items {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		if k, tid, ok := strings.Cut(s, ":"); ok && k != "" && tid != "" {
			out[strings.TrimSpace(k)] = strings.TrimSpace(tid)
		} else {
			out[s] = DefaultTenant
		}
	}
	return out
}
