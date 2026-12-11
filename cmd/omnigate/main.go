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

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/gateway"
	"github.com/Aksh9203/omnigate/internal/provider"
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

	gw, err := gateway.NewWithRouter(cfg, transport, rtr)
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
		log.Printf("omnigate listening on %s (providers=%d models=%d tenants=%d)",
			cfg.Server.Addr, len(cfg.Providers), len(cfg.Models), len(cfg.Tenants))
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
