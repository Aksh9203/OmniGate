package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/Aksh9203/omnigate/internal/cache"
	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/finops"
	"github.com/Aksh9203/omnigate/internal/gateway"
	"github.com/Aksh9203/omnigate/internal/guardrails"
	"github.com/Aksh9203/omnigate/internal/metrics"
	"github.com/Aksh9203/omnigate/internal/provider"
	"github.com/Aksh9203/omnigate/internal/ratelimit"
	"github.com/Aksh9203/omnigate/internal/router"
)

func main() {
	defaultConfigPath := os.Getenv("OMNIGATE_CONFIG")
	if defaultConfigPath == "" {
		defaultConfigPath = "configs/gateway.yaml"
	}

	configPath := flag.String("config", defaultConfigPath, "path to OmniGate YAML configuration file")
	addrOverride := flag.String("addr", "", "optional listen address override (e.g. :8080)")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("load config %q: %v", *configPath, err)
	}
	if *addrOverride != "" {
		cfg.Server.Addr = *addrOverride
	}

	transport := provider.NewTransport(cfg.Transport)
	httpClient := provider.NewHTTPClient(transport)

	providers := make(map[string]provider.Provider, len(cfg.Providers))
	for name, pCfg := range cfg.Providers {
		p, err := provider.NewFromConfig(name, pCfg, httpClient)
		if err != nil {
			transport.CloseIdleConnections()
			log.Fatalf("initialize provider %q: %v", name, err)
		}
		providers[name] = p
	}

	rtr, err := router.New(cfg, providers, router.RealClock{})
	if err != nil {
		transport.CloseIdleConnections()
		log.Fatalf("initialize router: %v", err)
	}

	var opts []gateway.Option

	// Prometheus metrics collector mounted on GET /metrics.
	promMetrics := metrics.New()
	opts = append(opts, gateway.WithMetrics(promMetrics))

	// Shared Redis client for atomic Lua rate limiting, L1 exact caching, and daily USD budgets.
	var rdb *redis.Client
	needRedis := cfg.RateLimit.Enabled || (cfg.Cache.Enabled && cfg.Cache.IsL1Enabled()) || (cfg.Guardrails.Enabled && cfg.Guardrails.Budget.Enabled)
	if needRedis && cfg.Redis.Addr != "" {
		rdb = redis.NewClient(&redis.Options{
			Addr:         cfg.Redis.Addr,
			Password:     cfg.Redis.Password,
			DB:           cfg.Redis.DB,
			DialTimeout:  cfg.Redis.DialTimeout,
			ReadTimeout:  cfg.Redis.ReadTimeout,
			WriteTimeout: cfg.Redis.WriteTimeout,
			PoolSize:     cfg.Redis.PoolSize,
		})
		defer func() {
			if err := rdb.Close(); err != nil {
				log.Printf("redis close error: %v", err)
			}
		}()

		pingCtx, pingCancel := context.WithTimeout(context.Background(), 2*time.Second)
		pingErr := rdb.Ping(pingCtx).Err()
		pingCancel()
		if pingErr != nil {
			failClosedRL := cfg.RateLimit.Enabled && !cfg.RateLimit.FailOpen()
			failClosedBudget := cfg.Guardrails.Enabled && cfg.Guardrails.Budget.Enabled && !cfg.Guardrails.Budget.FailOpen()
			if failClosedRL || failClosedBudget {
				transport.CloseIdleConnections()
				log.Fatalf("redis unreachable at %q and fail_open_on_redis_error=false: %v", cfg.Redis.Addr, pingErr)
			}
			log.Printf("WARN: redis unreachable at %q on startup (continuing gracefully): %v", cfg.Redis.Addr, pingErr)
		}
	}

	// Shared PostgreSQL pool for L2 pgvector semantic cache and FinOps usage_ledger.
	var pgPool *pgxpool.Pool
	if cfg.Postgres.DSN != "" {
		poolCfg, err := pgxpool.ParseConfig(cfg.Postgres.DSN)
		if err != nil {
			log.Printf("WARN: invalid postgres.dsn (using in-memory FinOps ledger, L2 disabled): %v", err)
		} else {
			poolCfg.MaxConns = cfg.Postgres.MaxConns
			poolCfg.MinConns = cfg.Postgres.MinConns
			poolCfg.MaxConnLifetime = cfg.Postgres.MaxConnLifetime

			pgCtx, pgCancel := context.WithTimeout(context.Background(), cfg.Postgres.ConnectTimeout)
			pool, err := pgxpool.NewWithConfig(pgCtx, poolCfg)
			if err != nil {
				pgCancel()
				log.Printf("WARN: postgres connect failed (using in-memory FinOps ledger, L2 disabled): %v", err)
			} else if pingErr := pool.Ping(pgCtx); pingErr != nil {
				pgCancel()
				pool.Close()
				log.Printf("WARN: postgres ping failed (using in-memory FinOps ledger, L2 disabled): %v", pingErr)
			} else {
				pgCancel()
				pgPool = pool
				defer pgPool.Close()
			}
		}
	}

	if cfg.RateLimit.Enabled {
		limiter := ratelimit.NewLimiter(rdb, cfg.RateLimit, ratelimit.RealClock{})
		opts = append(opts, gateway.WithRateLimiter(limiter))
	}

	// Runtime Guardrails (DLP, prompt injection, denylist, SSE output filter & daily USD budgets).
	if cfg.Guardrails.Enabled {
		guardEngine, err := guardrails.NewEngine(cfg.Guardrails)
		if err != nil {
			transport.CloseIdleConnections()
			log.Fatalf("initialize guardrails engine: %v", err)
		}
		opts = append(opts, gateway.WithGuardrails(guardEngine))

		if cfg.Guardrails.Budget.Enabled {
			budgetGuard := guardrails.NewBudgetGuard(rdb, cfg.Guardrails.Budget)
			opts = append(opts, gateway.WithBudgetGuard(budgetGuard))
		}
	}

	// Two-tier response cache: Redis L1 exact + PostgreSQL pgvector HNSW L2 semantic cache.
	if cfg.Cache.Enabled {
		var exactCache cache.ExactCache
		if cfg.Cache.IsL1Enabled() && rdb != nil {
			exactCache = cache.NewRedisExactCache(rdb, cfg.Cache.L1KeyPrefix)
		}

		var semanticStore cache.SemanticStore
		if cfg.Cache.IsL2Enabled() && pgPool != nil {
			pgStore := cache.NewPgVectorStore(pgPool)
			migCtx, migCancel := context.WithTimeout(context.Background(), 10*time.Second)
			if migErr := pgStore.Migrate(migCtx); migErr != nil {
				log.Printf("WARN: pgvector migration failed (disabling L2 semantic cache): %v", migErr)
			} else {
				semanticStore = pgStore
			}
			migCancel()
		}

		embedder, err := cache.NewEmbedderFromConfig(cfg.Cache.Embedder, httpClient)
		if err != nil {
			transport.CloseIdleConnections()
			log.Fatalf("initialize cache embedder: %v", err)
		}

		cacheMgr := cache.NewManager(cfg.Cache, exactCache, semanticStore, embedder)
		opts = append(opts, gateway.WithCache(cacheMgr))
	}

	// Async FinOps Metering Pipeline (buffered channel -> batched Postgres writer).
	var ledgerStore finops.LedgerStore = finops.NewMemoryLedgerStore()
	if pgPool != nil {
		pgLedger := finops.NewPgLedgerStore(pgPool)
		migCtx, migCancel := context.WithTimeout(context.Background(), 10*time.Second)
		if migErr := pgLedger.Migrate(migCtx); migErr != nil {
			log.Printf("WARN: usage_ledger migration failed (falling back to in-memory ledger): %v", migErr)
		} else {
			ledgerStore = pgLedger
		}
		migCancel()
	}
	ledgerWorker := finops.NewLedgerWorker(ledgerStore, finops.WorkerConfig{
		BufferSize:    finops.DefaultBufferSize,
		BatchSize:     finops.DefaultBatchSize,
		FlushInterval: finops.DefaultFlushInterval,
	})
	opts = append(opts, gateway.WithFinOps(ledgerWorker, finops.DefaultPricingRegistry()))

	gw, err := gateway.NewWithRouter(cfg, transport, rtr, opts...)
	if err != nil {
		transport.CloseIdleConnections()
		log.Fatalf("initialize gateway: %v", err)
	}
	defer gw.Close()

	srv := &http.Server{
		Addr:              cfg.Server.Addr,
		Handler:           gw.Handler(),
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout,
		ReadTimeout:       cfg.Server.ReadTimeout,
		WriteTimeout:      cfg.Server.WriteTimeout,
		IdleTimeout:       cfg.Server.IdleTimeout,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("omnigate listening on %s (providers=%d models=%d tenants=%d rate_limit=%v cache=%v metrics=/metrics)",
			cfg.Server.Addr, len(cfg.Providers), len(cfg.Models), len(cfg.Tenants), cfg.RateLimit.Enabled, cfg.Cache.Enabled)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("omnigate server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Printf("omnigate shutting down gracefully...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("omnigate shutdown error: %v", err)
	}
}
