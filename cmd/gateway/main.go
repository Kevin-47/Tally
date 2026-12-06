// Author: kevingeorge
//
// Command gateway runs the API Gateway in front of the core payments server,
// enforcing API-key authentication, SteadyFlow rate limiting, correlation IDs,
// and edge idempotency-key checks.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mkmbhs/ledger/internal/gateway"
	"github.com/mkmbhs/ledger/internal/metrics"
	"github.com/mkmbhs/ledger/internal/steadyflow"
	"github.com/mkmbhs/ledger/internal/tracing"
)

func main() {
	if err := run(); err != nil {
		log.Fatalf("gateway: %v", err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	listenAddr := env("GATEWAY_ADDR", ":8081")
	upstreamRaw := env("UPSTREAM_URL", "http://localhost:8080")
	redisAddr := os.Getenv("REDIS_ADDR")
	var apiKeys []string
	if raw := strings.TrimSpace(os.Getenv("GATEWAY_API_KEYS")); raw != "" {
		apiKeys = strings.Split(raw, ",")
	}

	upstream, err := url.Parse(upstreamRaw)
	if err != nil {
		return err
	}

	var rdb *redis.Client
	if redisAddr != "" {
		rdb = redis.NewClient(&redis.Options{Addr: redisAddr})
		if err := rdb.Ping(ctx).Err(); err != nil {
			log.Printf("redis ping (%s) failed, SteadyFlow will use in-memory failover: %v", redisAddr, err)
		} else {
			log.Printf("SteadyFlow connected to Redis on %s", redisAddr)
		}
		defer func() { _ = rdb.Close() }()
	}

	limiter := steadyflow.NewLimiter(rdb, steadyflow.WithObserver(func(alg steadyflow.Algorithm, allowed bool, backend string) {
		outcome := "allowed"
		if !allowed {
			outcome = "throttled"
		}
		metrics.RecordRateLimit(string(alg), outcome, backend)
	}))

	tp := tracing.Init("api-gateway")
	defer func() { _ = tp.Shutdown(context.Background()) }()

	gwHandler := gateway.NewHandler(gateway.Config{
		Upstream:           upstream,
		APIKeys:            apiKeys,
		Limiter:            limiter,
		RequireIdempotency: true,
	})

	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.Handle("/", tracing.HTTPMiddleware("api-gateway", gwHandler))

	srv := &http.Server{Addr: listenAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 1)
	go func() {
		log.Printf("API Gateway listening on %s -> %s (auth_keys=%d)", listenAddr, upstream.String(), len(apiKeys))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-errc:
		return err
	}

	shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shCtx)
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
