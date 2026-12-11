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

	"github.com/Aksh9203/omnigate/internal/mockupstream"
)

func main() {
	var (
		addr              = flag.String("addr", ":9000", "listen address")
		err429Rate        = flag.Float64("error_429_rate", 0.0, "probability (0..1) of returning 429 Too Many Requests")
		err503Rate        = flag.Float64("error_503_rate", 0.0, "probability (0..1) of returning 503 Service Unavailable")
		ttftMs            = flag.Int("ttft_ms", 10, "simulated time-to-first-token in milliseconds")
		tokenDelayMs      = flag.Int("token_delay_ms", 5, "delay between streamed tokens in milliseconds")
		tokensPerResponse = flag.Int("tokens_per_response", 12, "number of tokens emitted per completion")
	)
	flag.Parse()

	mockSrv := mockupstream.NewServer(mockupstream.ChaosConfig{
		Error429Rate:      *err429Rate,
		Error503Rate:      *err503Rate,
		TTFTMs:            *ttftMs,
		TokenDelayMs:      *tokenDelayMs,
		TokensPerResponse: *tokensPerResponse,
	})

	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           mockSrv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("mock-upstream listening on %s (429=%.2f 503=%.2f ttft=%dms token_delay=%dms tokens=%d)",
			*addr, *err429Rate, *err503Rate, *ttftMs, *tokenDelayMs, *tokensPerResponse)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("mock-upstream failed: %v", err)
		}
	}()

	<-ctx.Done()
	log.Printf("mock-upstream shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Printf("mock-upstream shutdown error: %v", err)
	}
}
