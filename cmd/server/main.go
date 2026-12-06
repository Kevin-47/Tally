// Author: kevingeorge
//
// Command server runs the ledger as a real service: a PostgreSQL-backed Service
// exposed over REST and gRPC, with Prometheus metrics, and an in-process outbox
// relay shipping transfer.posted events to Kafka.
//
// Configuration is via environment variables (12-factor); every long-running
// component is shut down gracefully on SIGINT/SIGTERM.
package main

import (
	"context"
	"errors"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	"github.com/mkmbhs/ledger"
	"github.com/mkmbhs/ledger/disputes"
	"github.com/mkmbhs/ledger/fraud"
	"github.com/mkmbhs/ledger/fx"
	"github.com/mkmbhs/ledger/internal/analytics"
	"github.com/mkmbhs/ledger/internal/consumer"
	"github.com/mkmbhs/ledger/internal/metrics"
	"github.com/mkmbhs/ledger/internal/outbox"
	"github.com/mkmbhs/ledger/internal/payment"
	"github.com/mkmbhs/ledger/internal/redislock"
	"github.com/mkmbhs/ledger/internal/resilience"
	"github.com/mkmbhs/ledger/internal/schema"
	"github.com/mkmbhs/ledger/internal/tracing"
	"github.com/mkmbhs/ledger/internal/transport/grpcsvc"
	"github.com/mkmbhs/ledger/internal/transport/rest"
	"github.com/mkmbhs/ledger/inventory"
	"github.com/mkmbhs/ledger/migrations"
	"github.com/mkmbhs/ledger/notification"
	"github.com/mkmbhs/ledger/order"
	"github.com/mkmbhs/ledger/postgres"
	"github.com/mkmbhs/ledger/reconcile"
)

type config struct {
	databaseURL  string
	kafkaBrokers []string
	kafkaTopic   string
	redisAddr    string
	httpAddr     string
	grpcAddr     string
	relayEvery   time.Duration

	// Retention (migrations/0005). pruneInterval gates the ticker: zero (the
	// default, and the demo stack's setting) disables pruning entirely.
	pruneInterval   time.Duration
	keyRetention    time.Duration
	outboxRetention time.Duration

	// Fraud detection configuration.
	fraudEnabled         bool
	fraudDryRun          bool
	fraudReviewThreshold int
	fraudBlockThreshold  int
	fraudBlocklist       []string

	// Inventory TTL expiry sweeper interval (0 disables).
	inventoryExpireEvery time.Duration

	// Phase 6: Reconciliation & ClickHouse analytics.
	reconcileEvery time.Duration
	clickhouseURL  string
}

func loadConfig() config {
	var blocklist []string
	if raw := strings.TrimSpace(os.Getenv("FRAUD_BLOCKLIST")); raw != "" {
		for _, item := range strings.Split(raw, ",") {
			if s := strings.TrimSpace(item); s != "" {
				blocklist = append(blocklist, s)
			}
		}
	}
	return config{
		databaseURL:  env("DATABASE_URL", "postgres://ledger:ledger@localhost:5432/ledger?sslmode=disable"),
		kafkaBrokers: strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ","),
		kafkaTopic:   env("KAFKA_TOPIC", "ledger.transfers"),
		redisAddr:    os.Getenv("REDIS_ADDR"),
		httpAddr:     env("HTTP_ADDR", ":8080"),
		grpcAddr:     env("GRPC_ADDR", ":9090"),
		relayEvery:   time.Second,

		pruneInterval:   envDuration("PRUNE_INTERVAL", 0),
		keyRetention:    envDuration("KEY_RETENTION", 30*24*time.Hour),
		outboxRetention: envDuration("OUTBOX_RETENTION", 7*24*time.Hour),

		fraudEnabled:         envBool("FRAUD_ENABLED", true),
		fraudDryRun:          envBool("FRAUD_DRY_RUN", false),
		fraudReviewThreshold: envInt("FRAUD_REVIEW_THRESHOLD", 50),
		fraudBlockThreshold:  envInt("FRAUD_BLOCK_THRESHOLD", 75),
		fraudBlocklist:       blocklist,

		inventoryExpireEvery: envDuration("INVENTORY_EXPIRE_INTERVAL", 5*time.Second),

		reconcileEvery: envDuration("RECONCILE_INTERVAL", time.Minute),
		clickhouseURL:  os.Getenv("CLICKHOUSE_URL"),
	}
}

func envBool(key string, def bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		log.Fatalf("invalid %s %q: %v", key, v, err)
	}
	return b
}

func envInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		log.Fatalf("invalid %s %q: %v", key, v, err)
	}
	return n
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// envDuration reads a Go duration (e.g. "1h", "720h") from the environment. A
// malformed value is a configuration bug worth failing loudly over.
func envDuration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		log.Fatalf("invalid %s %q: %v", key, v, err)
	}
	return d
}

func main() {
	if err := run(); err != nil {
		log.Fatalf("server: %v", err)
	}
}

func run() error {
	// Cancel everything on SIGINT/SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg := loadConfig()

	tp := tracing.Init("payments-core")
	defer func() { _ = tp.Shutdown(context.Background()) }()

	store, pool, err := postgres.Connect(ctx, cfg.databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	if err := migrate(ctx, pool); err != nil {
		return err
	}

	fraudCfg := fraud.DefaultConfig()
	fraudCfg.Enabled = cfg.fraudEnabled
	fraudCfg.DryRun = cfg.fraudDryRun
	fraudCfg.ReviewThreshold = cfg.fraudReviewThreshold
	fraudCfg.BlockThreshold = cfg.fraudBlockThreshold
	fraudCfg.Blocklist = cfg.fraudBlocklist
	fraudEngine := fraud.NewEngine(fraudCfg)
	if mlURL := os.Getenv("FRAUD_ML_URL"); mlURL != "" {
		fraudEngine.SetMLSidecar(fraud.NewMLSidecarClient(mlURL, nil))
		log.Printf("fraud ML sidecar enabled (%s)", mlURL)
	}
	log.Printf("fraud detection: enabled=%t dry_run=%t review_threshold=%d block_threshold=%d",
		fraudCfg.Enabled, fraudCfg.DryRun, fraudCfg.ReviewThreshold, fraudCfg.BlockThreshold)

	chSink := analytics.NewClickHouseSink(cfg.clickhouseURL, resilience.NewCircuitBreaker(resilience.DefaultConfig("clickhouse")))
	if chSink.Enabled() {
		log.Printf("clickhouse analytics sink enabled (%s)", cfg.clickhouseURL)
	}

	reviewStore := fraud.NewPGReviewStore(pool)
	svc := ledger.New(store, ledger.WithFraudChecker(&meteredFraudChecker{engine: fraudEngine, sink: chSink, reviews: reviewStore}))

	// Outbox relay as an in-process goroutine. This is the right model for a
	// single service; FOR UPDATE SKIP LOCKED keeps it safe if it is ever split
	// into a separate worker for horizontal scale.
	pub := outbox.NewKafkaPublisher(cfg.kafkaBrokers, cfg.kafkaTopic)
	defer pub.Close()
	relayDone := startRelay(ctx, outbox.NewRelay(pool, pub), pool, cfg.relayEvery)

	// Retention: an opt-in ticker applying ledger_prune (migrations/0005).
	// Disabled unless PRUNE_INTERVAL is set, so the demo stack keeps full
	// history. Retention must exceed the longest client retry horizon: a retry
	// arriving after its key was pruned becomes a new operation.
	var pruneDone <-chan struct{}
	if cfg.pruneInterval > 0 {
		// Fail at boot, not on every tick: retentions must be sane and the
		// schema must actually have ledger_prune (a database provisioned before
		// migration 0005 and never re-migrated would not).
		if cfg.keyRetention <= 0 || cfg.outboxRetention <= 0 {
			return errors.New("KEY_RETENTION and OUTBOX_RETENTION must be positive when PRUNE_INTERVAL is set")
		}
		var fn *string
		if err := pool.QueryRow(ctx, `SELECT to_regprocedure('ledger_prune(interval, interval)')::text`).Scan(&fn); err != nil {
			return err
		}
		if fn == nil {
			return errors.New("retention enabled but ledger_prune is missing: the schema predates migration 0005 — apply migrations/0005_retention.sql")
		}
		log.Printf("retention: pruning every %s (keys %s, published outbox %s)",
			cfg.pruneInterval, cfg.keyRetention, cfg.outboxRetention)
		pruneDone = startPruner(ctx, store, cfg)
	} else {
		closed := make(chan struct{})
		close(closed)
		pruneDone = closed
	}

	// DLQ manager: lets operators inspect, replay (re-publishing to Kafka), or
	// discard dead-lettered events via REST.
	dlqStore := consumer.NewPGStore(pool)
	dlqMgr := &serverDLQManager{store: dlqStore, pub: pub}

	// Inventory service + background TTL expiry sweeper.
	invSvc := inventory.New(inventory.NewPGStore(pool))
	invDone := startInventoryExpirer(ctx, invSvc, cfg.inventoryExpireEvery)

	// Redis distributed lock (optional: falls back to in-memory lock if REDIS_ADDR is unset).
	var locker redislock.Locker = redislock.NewMemLocker()
	if cfg.redisAddr != "" {
		rdb := redis.NewClient(&redis.Options{Addr: cfg.redisAddr})
		if err := rdb.Ping(ctx).Err(); err != nil {
			log.Printf("redis ping (%s) failed, using in-memory lock: %v", cfg.redisAddr, err)
			_ = rdb.Close()
		} else {
			defer func() { _ = rdb.Close() }()
			locker = redislock.NewRedisLocker(rdb)
			log.Printf("redis connected on %s (distributed saga locks enabled)", cfg.redisAddr)
		}
	}

	// Order Saga Orchestrator + startup crash recovery.
	ordOrch := order.NewOrchestrator(order.NewPGStore(pool), invSvc, svc, locker)
	if resumed, err := ordOrch.ResumeInFlight(ctx); err != nil {
		log.Printf("order recovery: %v", err)
	} else if resumed > 0 {
		log.Printf("order recovery: resumed %d in-flight saga(s)", resumed)
	}

	notifSvc := notification.New(notification.NewPGStore(pool), nil, notification.ChannelEmail, "")
	recRunner := reconcile.NewPGRunner(pool)
	recDone := startReconciler(ctx, recRunner, cfg.reconcileEvery)
	schemaReg := schema.DefaultRegistry()
	webhookProc := payment.NewWebhookProcessor(os.Getenv("STRIPE_WEBHOOK_SECRET"))
	fxSvc := fx.New(svc)
	disputeSvc := disputes.New(disputes.NewPGStore(pool), svc)

	// HTTP: /metrics plus the REST API wrapped in tracing + metrics middleware.
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.Handle("/", tracing.HTTPMiddleware("payments-core", metrics.HTTPMiddleware(rest.NewHandler(
		svc,
		rest.WithDLQManager(dlqMgr),
		rest.WithInventoryService(invSvc),
		rest.WithOrderOrchestrator(ordOrch),
		rest.WithNotificationService(notifSvc),
		rest.WithReconciler(recRunner),
		rest.WithSchemaRegistry(schemaReg),
		rest.WithFraudReviewStore(reviewStore),
		rest.WithWebhookProcessor(webhookProc),
		rest.WithFXService(fxSvc),
		rest.WithDisputeService(disputeSvc),
	))))
	httpSrv := &http.Server{Addr: cfg.httpAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	// gRPC with the metrics interceptor.
	grpcSrv := grpc.NewServer(grpc.UnaryInterceptor(metrics.UnaryServerInterceptor()))
	grpcsvc.Register(grpcSrv, svc)
	reflection.Register(grpcSrv) // lets grpcurl and other tools introspect the API
	lis, err := net.Listen("tcp", cfg.grpcAddr)
	if err != nil {
		return err
	}

	errc := make(chan error, 2)
	go func() {
		log.Printf("HTTP listening on %s", cfg.httpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()
	go func() {
		log.Printf("gRPC listening on %s", cfg.grpcAddr)
		if err := grpcSrv.Serve(lis); err != nil {
			errc <- err
		}
	}()

	// Wait for a shutdown signal or a fatal server error.
	select {
	case <-ctx.Done():
		log.Println("shutdown signal received")
	case err := <-errc:
		return err
	}

	// Graceful shutdown, bounded.
	shCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shCtx)
	grpcSrv.GracefulStop()
	<-relayDone // the relay loop stops when ctx is cancelled
	<-pruneDone
	<-invDone
	<-recDone
	log.Println("stopped cleanly")
	return nil
}

type meteredFraudChecker struct {
	engine  *fraud.Engine
	sink    *analytics.ClickHouseSink
	reviews fraud.ReviewStore
}

func (m *meteredFraudChecker) Evaluate(ctx context.Context, tx fraud.TransactionContext) (fraud.Assessment, error) {
	a, err := m.engine.Evaluate(ctx, tx)
	if err != nil {
		return a, err
	}
	ruleIDs := make([]string, len(a.Signals))
	for i, s := range a.Signals {
		ruleIDs[i] = s.RuleID
	}
	metrics.RecordFraudEvaluation(string(tx.Operation), string(a.Decision), a.Score, ruleIDs)
	if m.sink != nil && m.sink.Enabled() {
		row := analytics.ScoredTransaction{
			EventTime:     a.EvaluatedAt,
			TraceID:       tracing.TraceID(ctx),
			Operation:     string(tx.Operation),
			FromAccountID: tx.FromAccountID,
			ToAccountID:   tx.ToAccountID,
			Amount:        tx.Amount,
			Currency:      tx.Currency,
			FraudScore:    a.Score,
			Decision:      string(a.Decision),
		}
		go func() { _ = m.sink.RecordScoredTransaction(context.Background(), row) }()
	}
	if a.Decision != fraud.DecisionAllow {
		if m.reviews != nil {
			go func() { _, _ = m.reviews.SaveAssessment(context.Background(), tx, a) }()
		}
		log.Printf("fraud: op=%s from=%s to=%s amount=%d decision=%s score=%d dry_run=%t signals=%v",
			tx.Operation, tx.FromAccountID, tx.ToAccountID, tx.Amount, a.Decision, a.Score, a.DryRun, ruleIDs)
	}
	return a, nil
}

func (m *meteredFraudChecker) Record(tx fraud.TransactionContext) {
	m.engine.Record(tx)
}

type serverDLQManager struct {
	store *consumer.PGStore
	pub   outbox.Publisher
}

func (d *serverDLQManager) ListDLQ(ctx context.Context, status consumer.DLQStatus, limit int) ([]consumer.DLQRecord, error) {
	return d.store.ListDLQ(ctx, status, limit)
}

func (d *serverDLQManager) ReplayDLQ(ctx context.Context, id string) (consumer.DLQRecord, error) {
	proc := consumer.NewProcessor(d.store, func(ctx context.Context, msg consumer.Message) error {
		return d.pub.Publish(ctx, outbox.Event{
			ID:          msg.EventID,
			EventType:   msg.EventType,
			AggregateID: msg.AggregateID,
			Payload:     msg.Payload,
		})
	})
	rec, err := proc.ReplayDLQ(ctx, id)
	if err != nil {
		metrics.RecordDLQReplay("error")
		return rec, err
	}
	metrics.RecordDLQReplay("success")
	return rec, nil
}

func (d *serverDLQManager) DiscardDLQ(ctx context.Context, id string) error {
	return d.store.MarkDLQStatus(ctx, id, consumer.DLQDiscarded)
}

func startInventoryExpirer(ctx context.Context, svc *inventory.Service, every time.Duration) <-chan struct{} {
	done := make(chan struct{})
	if every <= 0 {
		close(done)
		return done
	}
	go func() {
		defer close(done)
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				n, err := svc.ExpireReservations(context.Background())
				if err != nil {
					log.Printf("inventory expire: %v", err)
				} else if n > 0 {
					metrics.AddInventoryExpired(n)
					log.Printf("inventory: expired %d stale reservation(s)", n)
				}
			}
		}
	}()
	return done
}

func startReconciler(ctx context.Context, runner reconcile.Runner, every time.Duration) <-chan struct{} {
	done := make(chan struct{})
	if every <= 0 {
		close(done)
		return done
	}
	go func() {
		defer close(done)
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				rep, err := runner.Run(context.Background())
				if err != nil {
					metrics.RecordReconcile("error", 0)
					log.Printf("reconcile: %v", err)
				} else {
					metrics.RecordReconcile(rep.Status, rep.MismatchesFound)
					if rep.MismatchesFound > 0 {
						log.Printf("reconcile ALERT: status=%s mismatches=%d", rep.Status, rep.MismatchesFound)
					}
				}
			}
		}
	}()
	return done
}

// startPruner applies the retention policy on a ticker until ctx is cancelled,
// returning a channel closed once the loop has exited. Pruning is maintenance,
// not correctness: an error is logged and retried on the next tick.
func startPruner(ctx context.Context, store *postgres.Store, cfg config) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(cfg.pruneInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				st, err := store.Prune(context.Background(), cfg.keyRetention, cfg.outboxRetention)
				if err != nil {
					log.Printf("prune: %v", err)
				} else if st.TransferKeysNulled+st.HoldKeysNulled+st.OutboxRowsDeleted > 0 {
					log.Printf("prune: nulled %d transfer + %d hold key(s), deleted %d outbox row(s)",
						st.TransferKeysNulled, st.HoldKeysNulled, st.OutboxRowsDeleted)
				}
			}
		}
	}()
	return done
}

// startRelay drains the outbox to Kafka on a ticker until ctx is cancelled,
// recording throughput and backlog metrics on each tick. It returns a channel
// closed once the loop has exited.
func startRelay(ctx context.Context, relay *outbox.Relay, pool *pgxpool.Pool, every time.Duration) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				// Batches of 1000 let a backlog (say, after a broker outage or a
				// load test) recover at ~1000 events/s rather than trickling out.
				n, err := relay.Drain(context.Background(), 1000)
				metrics.AddOutboxPublished(n) // counts rows delivered even when the batch later failed
				if err != nil {
					log.Printf("relay: %v", err)
				} else if n > 0 {
					log.Printf("relay: published %d event(s)", n)
				}
				// Backlog gauges: how many rows still await publication and how
				// old the oldest is. The partial index on unpublished rows keeps
				// this a cheap scan of just the tail.
				var unpublished int64
				var lagSeconds float64
				if err := pool.QueryRow(context.Background(), `
					SELECT count(*), coalesce(extract(epoch FROM now() - min(created_at)), 0)
					FROM outbox WHERE published_at IS NULL`).Scan(&unpublished, &lagSeconds); err != nil {
					log.Printf("outbox backlog probe: %v", err)
				} else {
					metrics.SetOutboxBacklog(unpublished, time.Duration(lagSeconds*float64(time.Second)))
				}
			}
		}
	}()
	return done
}

// migrate applies embedded SQL migrations in filename order, tracking applied
// files in schema_migrations so incremental migrations (e.g. 0006+) apply
// cleanly even against an existing database volume.
func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	if _, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			filename   TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`); err != nil {
		return err
	}

	// If accounts already exists from before schema_migrations was introduced,
	// mark 0001..0005 as already applied so we only run newer migrations.
	var accountsPresent *string
	if err := pool.QueryRow(ctx, `SELECT to_regclass('public.accounts')`).Scan(&accountsPresent); err != nil {
		return err
	}
	if accountsPresent != nil {
		for _, legacy := range []string{
			"0001_init.sql",
			"0002_outbox.sql",
			"0003_entries_must_balance.sql",
			"0004_multi_leg_postings.sql",
			"0005_retention.sql",
		} {
			if _, err := pool.Exec(ctx, `
				INSERT INTO schema_migrations (filename) VALUES ($1)
				ON CONFLICT (filename) DO NOTHING`, legacy); err != nil {
				return err
			}
		}
	}

	files, err := fs.Glob(migrations.FS, "*.sql")
	if err != nil {
		return err
	}
	sort.Strings(files)
	for _, f := range files {
		var applied bool
		if err := pool.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE filename = $1)`, f).Scan(&applied); err != nil {
			return err
		}
		if applied {
			continue
		}
		sql, err := migrations.FS.ReadFile(f)
		if err != nil {
			return err
		}
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			return err
		}
		if _, err := pool.Exec(ctx, `INSERT INTO schema_migrations (filename) VALUES ($1)`, f); err != nil {
			return err
		}
		log.Printf("applied migration %s", f)
	}
	return nil
}
