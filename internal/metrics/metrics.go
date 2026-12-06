// Package metrics provides Prometheus instrumentation for the ledger's HTTP and
// gRPC transports. It keeps a private registry so the ledger's series never
// collide with another process that shares the global default registry, and
// exposes that registry through Handler. The HTTP middleware and the gRPC
// interceptor are the two hooks cmd/server wires into each transport, so both
// surfaces report request counts and latency the same way.
package metrics

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// registry is the ledger's own collector registry. Using a dedicated registry
// (rather than prometheus.DefaultRegisterer) keeps the exported metrics scoped
// to this package and avoids duplicate-registration panics when embedded.
var registry = prometheus.NewRegistry()

// factory registers every metric below against the private registry.
var factory = promauto.With(registry)

var (
	httpRequests = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ledger_http_requests_total",
			Help: "Total HTTP requests by method, route and status code.",
		},
		[]string{"method", "route", "status"},
	)
	httpLatency = factory.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "ledger_http_request_duration_seconds",
			Help:    "HTTP request latency in seconds by method and route.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method", "route"},
	)
	grpcRequests = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ledger_grpc_requests_total",
			Help: "Total gRPC requests by method and response code.",
		},
		[]string{"method", "code"},
	)
	grpcLatency = factory.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "ledger_grpc_request_duration_seconds",
			Help:    "gRPC request latency in seconds by method.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method"},
	)
	outboxPublished = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "ledger_outbox_published_total",
			Help: "Total outbox event deliveries to the broker (at-least-once: a redelivered event counts again).",
		},
	)
	outboxUnpublished = factory.NewGauge(
		prometheus.GaugeOpts{
			Name: "ledger_outbox_unpublished",
			Help: "Outbox rows not yet published (the relay's backlog).",
		},
	)
	outboxLag = factory.NewGauge(
		prometheus.GaugeOpts{
			Name: "ledger_outbox_lag_seconds",
			Help: "Age in seconds of the oldest unpublished outbox row; 0 when the backlog is empty.",
		},
	)
	fraudEvaluations = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ledger_fraud_evaluations_total",
			Help: "Total fraud evaluations by operation and decision.",
		},
		[]string{"operation", "decision"},
	)
	fraudScore = factory.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "ledger_fraud_score",
			Help:    "Distribution of fraud risk scores (0-100).",
			Buckets: []float64{0, 10, 25, 50, 75, 90, 100},
		},
	)
	fraudRuleTriggers = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ledger_fraud_rule_triggers_total",
			Help: "Total times each fraud rule triggered.",
		},
		[]string{"rule"},
	)
	consumerEvents = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ledger_consumer_events_total",
			Help: "Total Kafka consumer events by outcome (processed, duplicate, dlq).",
		},
		[]string{"status"},
	)
	dlqReplays = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ledger_dlq_replays_total",
			Help: "Total DLQ replay attempts by outcome (success, error).",
		},
		[]string{"outcome"},
	)
	inventoryActions = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ledger_inventory_reservations_total",
			Help: "Total inventory reservation actions by action and outcome.",
		},
		[]string{"action", "outcome"},
	)
	inventoryExpired = factory.NewCounter(
		prometheus.CounterOpts{
			Name: "ledger_inventory_expired_total",
			Help: "Total inventory reservations released by TTL expiry.",
		},
	)
	ordersTotal = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ledger_orders_total",
			Help: "Total orchestrated orders by terminal saga status.",
		},
		[]string{"status"},
	)
	rateLimitRequests = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ledger_ratelimit_requests_total",
			Help: "Total SteadyFlow rate-limit checks by algorithm, outcome, and backend.",
		},
		[]string{"algorithm", "outcome", "backend"},
	)
	notificationsTotal = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ledger_notifications_total",
			Help: "Total notifications dispatched by channel and status.",
		},
		[]string{"channel", "status"},
	)
	reconcileRuns = factory.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ledger_reconcile_runs_total",
			Help: "Total ledger reconciliation runs by status (clean, mismatch, error).",
		},
		[]string{"status"},
	)
	reconcileMismatches = factory.NewGauge(
		prometheus.GaugeOpts{
			Name: "ledger_reconcile_mismatches",
			Help: "Number of mismatches detected in the latest ledger reconciliation run.",
		},
	)
)

// Handler returns the /metrics endpoint that exposes the private registry.
func Handler() http.Handler {
	return promhttp.HandlerFor(registry, promhttp.HandlerOpts{})
}

// AddOutboxPublished counts events the relay delivered to the broker.
func AddOutboxPublished(n int) { outboxPublished.Add(float64(n)) }

// SetOutboxBacklog records the relay's current backlog: how many rows await
// publication and how old the oldest of them is. A healthy relay keeps both
// near zero; a broker outage makes both climb (and nothing is lost — see the
// outbox package).
func SetOutboxBacklog(unpublished int64, lag time.Duration) {
	outboxUnpublished.Set(float64(unpublished))
	outboxLag.Set(lag.Seconds())
}

// RecordFraudEvaluation records the outcome, risk score, and triggered rules of
// a fraud check.
func RecordFraudEvaluation(operation, decision string, score int, ruleIDs []string) {
	fraudEvaluations.WithLabelValues(operation, decision).Inc()
	fraudScore.Observe(float64(score))
	for _, r := range ruleIDs {
		fraudRuleTriggers.WithLabelValues(r).Inc()
	}
}

// RecordConsumerEvent counts a consumer processing outcome.
func RecordConsumerEvent(status string) {
	consumerEvents.WithLabelValues(status).Inc()
}

// RecordDLQReplay counts a DLQ replay attempt outcome.
func RecordDLQReplay(outcome string) {
	dlqReplays.WithLabelValues(outcome).Inc()
}

// RecordInventoryAction counts an inventory reservation action outcome.
func RecordInventoryAction(action, outcome string) {
	inventoryActions.WithLabelValues(action, outcome).Inc()
}

// AddInventoryExpired counts reservations released by TTL expiry.
func AddInventoryExpired(n int) {
	if n > 0 {
		inventoryExpired.Add(float64(n))
	}
}

// RecordOrderStatus counts an order's saga outcome.
func RecordOrderStatus(status string) {
	ordersTotal.WithLabelValues(status).Inc()
}

// RecordRateLimit counts a SteadyFlow rate-limit evaluation.
func RecordRateLimit(algorithm, outcome, backend string) {
	rateLimitRequests.WithLabelValues(algorithm, outcome, backend).Inc()
}

// RecordNotification counts a notification dispatch outcome.
func RecordNotification(channel, status string) {
	notificationsTotal.WithLabelValues(channel, status).Inc()
}

// RecordReconcile records the outcome and mismatch count of a reconciliation run.
func RecordReconcile(status string, mismatches int) {
	reconcileRuns.WithLabelValues(status).Inc()
	reconcileMismatches.Set(float64(mismatches))
}

// HTTPMiddleware wraps next, counting every request and observing its latency,
// labelled by method, matched route and status code. It must be mounted outside
// the router so the router can populate the request's matched Pattern before the
// labels are read.
func HTTPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		route := routeOf(r)
		httpRequests.WithLabelValues(r.Method, route, strconv.Itoa(rec.status)).Inc()
		httpLatency.WithLabelValues(r.Method, route).Observe(time.Since(start).Seconds())
	})
}

// UnaryServerInterceptor returns a gRPC interceptor that counts every unary call
// and observes its latency, labelled by full method and gRPC status code.
func UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		grpcRequests.WithLabelValues(info.FullMethod, status.Code(err).String()).Inc()
		grpcLatency.WithLabelValues(info.FullMethod).Observe(time.Since(start).Seconds())
		return resp, err
	}
}

// routeOf returns the router's matched pattern as a low-cardinality route label.
// Unmatched requests (404s) collapse to a single bucket so raw paths never
// explode the metric's cardinality.
func routeOf(r *http.Request) string {
	if r.Pattern != "" {
		return r.Pattern
	}
	return "unmatched"
}

// statusRecorder captures the response status code for the metrics labels while
// transparently delegating writes to the wrapped ResponseWriter.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}
