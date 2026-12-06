// Author: kevingeorge
package tracing

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
)

func TestTracing_HTTPAndKafkaPropagation(t *testing.T) {
	tp := Init("test-service")
	defer func() { _ = tp.Shutdown(context.Background()) }()

	var capturedTraceID string
	var kafkaHeaders []kafka.Header

	h := HTTPMiddleware("test-service", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedTraceID = TraceID(r.Context())
		kafkaHeaders = InjectKafkaHeaders(r.Context(), nil)
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodPost, "/v1/orders", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if capturedTraceID == "" || rec.Header().Get("X-Trace-ID") != capturedTraceID {
		t.Fatalf("trace_id mismatch: captured=%q header=%q", capturedTraceID, rec.Header().Get("X-Trace-ID"))
	}

	// Verify Kafka consumer extracts the exact same trace ID.
	extractedCtx := ExtractKafkaContext(context.Background(), kafkaHeaders)
	_, child := otel.Tracer("consumer").Start(extractedCtx, "consume")
	defer child.End()
	if got := child.SpanContext().TraceID().String(); got != capturedTraceID {
		t.Fatalf("kafka trace_id = %q, want %q", got, capturedTraceID)
	}
}
