// Author: kevingeorge
package schema

import (
	"errors"
	"testing"
)

func TestRegistry_ValidateAndEnvelope(t *testing.T) {
	reg := DefaultRegistry()

	valid := []byte(`{"id":"ord-1","capture_transfer_id":"tr-1","status":"CONFIRMED"}`)
	env, err := reg.WrapEnvelope("order.confirmed", 1, "trace-123", valid)
	if err != nil {
		t.Fatalf("WrapEnvelope: %v", err)
	}
	if env.SchemaVersion != 1 || env.TraceID != "trace-123" {
		t.Fatalf("unexpected envelope: %+v", env)
	}

	// Missing required field fails validation.
	invalid := []byte(`{"id":"ord-1","status":"CONFIRMED"}`)
	if err := reg.Validate("order.confirmed", 1, invalid); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("expected ErrSchemaMismatch, got %v", err)
	}

	// Unknown version fails.
	if err := reg.Validate("order.confirmed", 99, valid); !errors.Is(err, ErrUnknownSchema) {
		t.Fatalf("expected ErrUnknownSchema, got %v", err)
	}
}
