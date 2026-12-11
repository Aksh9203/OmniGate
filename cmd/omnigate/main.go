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

	"github.com/redis/go-redis/v9"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/gateway"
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
	if cfg.RateLimit.Enabled {
		rdb := redis.NewClient(&redis.Options{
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
			if !cfg.RateLimit.FailOpen() {
				transport.CloseIdleConnections()
				log.Fatalf("redis unreachable at %q and fail_open_on_redis_error=false: %v", cfg.Redis.Addr, pingErr)
			}
			log.Printf("WARN: redis unreachable at %q on startup (fail-open enabled): %v", cfg.Redis.Addr, pingErr)
		}

		limiter := ratelimit.NewLimiter(rdb, cfg.RateLimit, ratelimit.RealClock{})
		opts = append(opts, gateway.WithRateLimiter(limiter))
	}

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
		log.Printf("omnigate listening on %s (providers=%d models=%d tenants=%d rate_limit=%v)",
			cfg.Server.Addr, len(cfg.Providers), len(cfg.Models), len(cfg.Tenants), cfg.RateLimit.Enabled)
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
