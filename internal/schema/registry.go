// Author: kevingeorge
//
// Package schema provides a lightweight event contract & schema registry with
// versioned JSON Schemas and envelope validation for Kafka domain events.
package schema

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrUnknownSchema  = errors.New("schema: unknown event type or version")
	ErrSchemaMismatch = errors.New("schema: payload failed contract validation")
)

// EventSchema defines a versioned JSON event contract.
type EventSchema struct {
	EventType      string   `json:"event_type"`
	Version        int      `json:"version"`
	Description    string   `json:"description"`
	RequiredFields []string `json:"required_fields"`
}

// Envelope wraps a domain event payload with schema version and trace metadata.
type Envelope struct {
	SchemaVersion int             `json:"schema_version"`
	EventType     string          `json:"event_type"`
	TraceID       string          `json:"trace_id,omitempty"`
	Timestamp     time.Time       `json:"timestamp"`
	Payload       json.RawMessage `json:"payload"`
}

// Registry stores and validates versioned event schemas.
type Registry struct {
	mu      sync.RWMutex
	schemas map[string]EventSchema
}

// DefaultRegistry returns a Registry pre-populated with all v1 contracts for
// payments-platform-core (ledger, inventory, and order saga events).
func DefaultRegistry() *Registry {
	r := &Registry{schemas: make(map[string]EventSchema)}
	for _, s := range []EventSchema{
		{EventType: "transfer.posted", Version: 1, Description: "Double-entry transfer posted to ledger", RequiredFields: []string{"ID", "Currency", "Status", "Entries"}},
		{EventType: "stock.reserved", Version: 1, Description: "Inventory reserved with TTL", RequiredFields: []string{"id", "sku", "quantity", "status"}},
		{EventType: "stock.committed", Version: 1, Description: "Inventory reservation committed", RequiredFields: []string{"id", "sku", "quantity", "status"}},
		{EventType: "stock.released", Version: 1, Description: "Inventory reservation released", RequiredFields: []string{"id", "sku", "quantity", "status"}},
		{EventType: "stock.expired", Version: 1, Description: "Inventory reservation expired by TTL sweeper", RequiredFields: []string{"id", "sku", "quantity", "status"}},
		{EventType: "order.created", Version: 1, Description: "Order saga initialized", RequiredFields: []string{"id", "customer_account_id", "merchant_account_id", "sku", "amount", "status"}},
		{EventType: "order.stock_reserved", Version: 1, Description: "Order saga reserved stock", RequiredFields: []string{"id", "reservation_id", "status"}},
		{EventType: "order.payment_authorized", Version: 1, Description: "Order saga authorized payment hold", RequiredFields: []string{"id", "hold_id", "status"}},
		{EventType: "order.confirmed", Version: 1, Description: "Order saga captured payment and confirmed", RequiredFields: []string{"id", "capture_transfer_id", "status"}},
		{EventType: "order.rejected", Version: 1, Description: "Order saga rejected by fraud detection", RequiredFields: []string{"id", "status", "failure_reason"}},
		{EventType: "order.payment_failed", Version: 1, Description: "Order saga payment authorization failed", RequiredFields: []string{"id", "status", "failure_reason"}},
		{EventType: "order.cancelled", Version: 1, Description: "Order saga cancelled and compensated", RequiredFields: []string{"id", "status"}},
	} {
		r.Register(s)
	}
	return r
}

func key(eventType string, version int) string {
	return fmt.Sprintf("%s:v%d", eventType, version)
}

func (r *Registry) Register(s EventSchema) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.schemas[key(s.EventType, s.Version)] = s
}

func (r *Registry) List() []EventSchema {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]EventSchema, 0, len(r.schemas))
	for _, s := range r.schemas {
		out = append(out, s)
	}
	return out
}

// Validate checks that payload is valid JSON and contains all required fields
// declared by (eventType, version).
func (r *Registry) Validate(eventType string, version int, payload []byte) error {
	r.mu.RLock()
	s, ok := r.schemas[key(eventType, version)]
	r.mu.RUnlock()
	if !ok {
		return fmt.Errorf("%w: %s v%d", ErrUnknownSchema, eventType, version)
	}
	var obj map[string]any
	if err := json.Unmarshal(payload, &obj); err != nil {
		return fmt.Errorf("%w: %v", ErrSchemaMismatch, err)
	}
	for _, req := range s.RequiredFields {
		v, exists := obj[req]
		if !exists || v == nil {
			return fmt.Errorf("%w: missing required field %q", ErrSchemaMismatch, req)
		}
	}
	return nil
}

// WrapEnvelope validates payload and wraps it in a versioned Envelope.
func (r *Registry) WrapEnvelope(eventType string, version int, traceID string, payload []byte) (Envelope, error) {
	if err := r.Validate(eventType, version, payload); err != nil {
		return Envelope{}, err
	}
	return Envelope{
		SchemaVersion: version,
		EventType:     eventType,
		TraceID:       traceID,
		Timestamp:     time.Now().UTC(),
		Payload:       json.RawMessage(payload),
	}, nil
}
