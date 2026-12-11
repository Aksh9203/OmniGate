package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/Aksh9203/omnigate/internal/cache"
	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/finops"
	"github.com/Aksh9203/omnigate/internal/gateway"
	"github.com/Aksh9203/omnigate/internal/metrics"
	"github.com/Aksh9203/omnigate/internal/mockupstream"
	"github.com/Aksh9203/omnigate/internal/openai"
	"github.com/Aksh9203/omnigate/internal/provider"
	"github.com/Aksh9203/omnigate/internal/ratelimit"
)

// BenchmarkGatewayEndToEndSteadyLoad measures real end-to-end HTTP throughput (req/s) and
// proxy-only overhead percentiles (p50/p95/p99 ms) with all subsystems active (Redis Lua rate limit,
// L1+L2 cache with 30% repeated prompts, router, Prometheus, and async FinOps ledger).
func BenchmarkGatewayEndToEndSteadyLoad(b *testing.B) {
	mr := miniredis.RunT(b)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), PoolSize: 128})
	b.Cleanup(func() { _ = rdb.Close() })

	mockSrv := mockupstream.NewServer(mockupstream.ChaosConfig{
		TTFTMs:            0,
		TokenDelayMs:      0,
		TokensPerResponse: 6,
	})
	mockHTTP := httptest.NewServer(mockSrv.Handler())

	l1On, l2On, failOpen := true, true, true
	maxTemp := 0.2
	rlCfg := config.RateLimitConfig{
		Enabled:                 true,
		FailOpenOnRedisError:    &failOpen,
		DefaultMaxTokensReserve: 32,
		KeyPrefix:               "rl",
		KeyTTL:                  2 * time.Minute,
	}
	cacheCfg := config.CacheConfig{
		Enabled:             true,
		L1Enabled:           &l1On,
		L1TTL:               15 * time.Minute,
		L1KeyPrefix:         "cache:l1",
		L2Enabled:           &l2On,
		L2TTL:               1 * time.Hour,
		SimilarityThreshold: 0.95,
		MaxTemperature:      &maxTemp,
		WriteWorkers:        4,
		WriteQueueSize:      512,
		Embedder: config.EmbedderConfig{
			Type:       "mock",
			Dimensions: 384,
			Timeout:    2 * time.Second,
		},
	}

	cfg := &config.Config{
		Transport: config.TransportConfig{
			MaxIdleConns:          512,
			MaxIdleConnsPerHost:   128,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: 10 * time.Second,
			DialTimeout:           2 * time.Second,
			TLSHandshakeTimeout:   5 * time.Second,
		},
		RateLimit: rlCfg,
		Cache:     cacheCfg,
		Providers: map[string]config.ProviderConfig{
			"openai-mock": {
				Type:    config.ProviderTypeOpenAI,
				BaseURL: mockHTTP.URL,
				APIKey:  "mock-key",
				Timeout: 10 * time.Second,
			},
		},
		Models: map[string]config.ModelRoute{
			"smart-fast": {
				Targets: []config.RouteTarget{
					{Provider: "openai-mock", Model: "gpt-4o-mini", Priority: 1, TTFTTimeout: 2 * time.Second},
				},
			},
		},
		Tenants: []config.TenantConfig{
			{
				ID:       "tenant-bench",
				Name:     "Bench",
				APIKey:   "bench-key",
				Tier:     "enterprise",
				RPMLimit: 1000000,
				TPMLimit: 100000000,
			},
		},
	}

	limiter := ratelimit.NewLimiter(rdb, rlCfg, ratelimit.RealClock{})
	cacheMgr := cache.NewManager(
		cacheCfg,
		cache.NewRedisExactCache(rdb, cacheCfg.L1KeyPrefix),
		cache.NewMemorySemanticStore(),
		cache.NewMockEmbedder(384),
	)
	ledgerWorker := finops.NewLedgerWorker(finops.NewMemoryLedgerStore(), finops.WorkerConfig{
		BufferSize:    4096,
		BatchSize:     200,
		FlushInterval: 500 * time.Millisecond,
	})
	promMetrics := metrics.New()

	gw, err := gateway.New(
		cfg,
		gateway.WithRateLimiter(limiter),
		gateway.WithCache(cacheMgr),
		gateway.WithMetrics(promMetrics),
		gateway.WithFinOps(ledgerWorker, finops.DefaultPricingRegistry()),
	)
	if err != nil {
		mockHTTP.Close()
		b.Fatalf("gateway.New failed: %v", err)
	}
	gwHTTP := httptest.NewServer(gw.Handler())

	tr := provider.NewTransport(cfg.Transport)
	client := provider.NewHTTPClient(tr)
	b.Cleanup(func() {
		tr.CloseIdleConnections()
		gwHTTP.Close()
		gw.Close()
		mockHTTP.Close()
	})

	cachedPayload, _ := json.Marshal(openai.ChatCompletionRequest{
		Model:    "smart-fast",
		Messages: []openai.Message{{Role: "user", Content: openai.StringContent("How do I reset my account password?")}},
		Stream:   false,
	})
	streamPayload, _ := json.Marshal(openai.ChatCompletionRequest{
		Model:    "smart-fast",
		Messages: []openai.Message{{Role: "user", Content: openai.StringContent("How do I reset my account password?")}},
		Stream:   true,
	})

	// Seed the cached prompt once.
	seedReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, gwHTTP.URL+"/v1/chat/completions", bytes.NewReader(cachedPayload))
	seedReq.Header.Set("Authorization", "Bearer bench-key")
	seedResp, err := client.Do(seedReq)
	if err != nil {
		b.Fatalf("seed request failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, seedResp.Body)
	seedResp.Body.Close()
	cacheMgr.WaitIdle(2 * time.Second)

	var (
		mu        sync.Mutex
		overheads = make([]float64, 0, 2048)
		seq       atomic.Int64
		totalReqs atomic.Int64
	)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := seq.Add(1)
			var body []byte
			switch {
			case n%10 < 3:
				if n%2 == 0 {
					body = streamPayload
				} else {
					body = cachedPayload
				}
			default:
				stream := n%2 == 0
				body = []byte(fmt.Sprintf(`{"model":"smart-fast","stream":%t,"messages":[{"role":"user","content":"bench prompt %d"}]}`, stream, n))
			}

			req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, gwHTTP.URL+"/v1/chat/completions", bytes.NewReader(body))
			req.Header.Set("Authorization", "Bearer bench-key")
			req.Header.Set("X-Feature", "bench")
			req.Header.Set("Content-Type", "application/json")

			resp, err := client.Do(req)
			if err != nil {
				b.Errorf("request failed: %v", err)
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				b.Errorf("unexpected status %d", resp.StatusCode)
				return
			}
			totalReqs.Add(1)
			if raw := resp.Header.Get("X-OmniGate-Proxy-Overhead-Ms"); raw != "" {
				if v, pErr := strconv.ParseFloat(raw, 64); pErr == nil {
					mu.Lock()
					overheads = append(overheads, v)
					mu.Unlock()
				}
			}
		}
	})
	b.StopTimer()

	elapsed := b.Elapsed()
	if elapsed > 0 {
		b.ReportMetric(float64(totalReqs.Load())/elapsed.Seconds(), "req/s")
	}
	if len(overheads) > 0 {
		sort.Float64s(overheads)
		b.ReportMetric(percentile(overheads, 0.50), "overhead_p50_ms")
		b.ReportMetric(percentile(overheads, 0.95), "overhead_p95_ms")
		b.ReportMetric(percentile(overheads, 0.99), "overhead_p99_ms")
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
