package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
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
	"github.com/Aksh9203/omnigate/internal/router"
)

func TestE2EPrometheusMetricsAndFinOpsSummary(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	// Primary OpenAI always returns 503 -> forces transparent failover to Backup Anthropic.
	primaryMock := mockupstream.NewServer(mockupstream.ChaosConfig{
		Error503Rate:      1.0,
		TTFTMs:            2,
		TokenDelayMs:      1,
		TokensPerResponse: 6,
	})
	primaryHTTP := httptest.NewServer(primaryMock.Handler())

	backupMock := mockupstream.NewServer(mockupstream.ChaosConfig{
		Error503Rate:      0.0,
		TTFTMs:            5,
		TokenDelayMs:      1,
		TokensPerResponse: 6,
	})
	backupHTTP := httptest.NewServer(backupMock.Handler())

	l1On, l2On, failOpen := true, true, false
	maxTemp := 0.2
	rlCfg := config.RateLimitConfig{
		Enabled:                 true,
		FailOpenOnRedisError:    &failOpen,
		DefaultMaxTokensReserve: 50,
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
		WriteWorkers:        2,
		WriteQueueSize:      64,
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
		CircuitBreaker: config.CircuitBreakerConfig{
			Window:         30 * time.Second,
			BucketDuration: 1 * time.Second,
			MinSamples:     5,
			MaxErrorRate:   0.30,
			TTFTSLO:        500 * time.Millisecond,
			MaxSlowRate:    0.50,
			OpenCooldown:   15 * time.Second,
			ProbeRequests:  3,
		},
		RateLimit: rlCfg,
		Cache:     cacheCfg,
		Providers: map[string]config.ProviderConfig{
			"openai-primary": {
				Type:    config.ProviderTypeOpenAI,
				BaseURL: primaryHTTP.URL,
				APIKey:  "mock-openai-key",
				Timeout: 10 * time.Second,
			},
			"anthropic-backup": {
				Type:             config.ProviderTypeAnthropic,
				BaseURL:          backupHTTP.URL,
				APIKey:           "mock-anthropic-key",
				AnthropicVersion: "2023-06-01",
				Timeout:          10 * time.Second,
			},
		},
		Models: map[string]config.ModelRoute{
			"smart-fast": {
				Targets: []config.RouteTarget{
					{Provider: "openai-primary", Model: "gpt-4o-mini", Priority: 1, TTFTTimeout: 500 * time.Millisecond},
					{Provider: "anthropic-backup", Model: "claude-3-5-haiku-20241022", Priority: 2, TTFTTimeout: 2 * time.Second},
				},
			},
		},
		Tenants: []config.TenantConfig{
			{
				ID:       "tenant-acme",
				Name:     "Acme",
				APIKey:   "acme-key",
				Tier:     "pro",
				RPMLimit: 3, // 3 allowed (miss+failover, L1 hit, L2 hit), 4th -> 429!
				TPMLimit: 100000,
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
	ledgerStore := finops.NewMemoryLedgerStore()
	ledgerWorker := finops.NewLedgerWorker(ledgerStore, finops.WorkerConfig{
		BufferSize:    4096,
		BatchSize:     10,
		FlushInterval: 50 * time.Millisecond,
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
		t.Fatalf("gateway.New failed: %v", err)
	}
	gwHTTP := httptest.NewServer(gw.Handler())

	tr := provider.NewTransport(cfg.Transport)
	client := provider.NewHTTPClient(tr)
	t.Cleanup(func() {
		tr.CloseIdleConnections()
		gwHTTP.Close()
		gw.Close()
		primaryHTTP.Close()
		backupHTTP.Close()
	})

	postChat := func(prompt string) *http.Response {
		payload, _ := json.Marshal(openai.ChatCompletionRequest{
			Model: "smart-fast",
			Messages: []openai.Message{
				{Role: "system", Content: openai.StringContent("You are checkout assistant.")},
				{Role: "user", Content: openai.StringContent(prompt)},
			},
			Stream: false,
		})
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, gwHTTP.URL+"/v1/chat/completions", bytes.NewReader(payload))
		req.Header.Set("Authorization", "Bearer acme-key")
		req.Header.Set("X-Feature", "checkout-assistant")
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("POST /v1/chat/completions failed: %v", err)
		}
		return resp
	}

	// 1. Cold miss -> Primary 503 -> transparent failover to Backup Anthropic.
	r1 := postChat("How do I reset my account password?")
	_, _ = io.Copy(io.Discard, r1.Body)
	r1.Body.Close()
	if r1.StatusCode != http.StatusOK || r1.Header.Get("X-OmniGate-Failover-Count") != "1" {
		t.Fatalf("req 1 expected 200 failover=1, got status=%d failover=%q", r1.StatusCode, r1.Header.Get("X-OmniGate-Failover-Count"))
	}
	if !cacheMgr.WaitIdle(2 * time.Second) {
		t.Fatal("timed out waiting for async cache write")
	}

	// 2. Identical prompt -> L1 cache hit (HIT-L1).
	r2 := postChat("How do I reset my account password?")
	_, _ = io.Copy(io.Discard, r2.Body)
	r2.Body.Close()
	if r2.StatusCode != http.StatusOK || r2.Header.Get("X-OmniGate-Cache") != cache.StatusHitL1 {
		t.Fatalf("req 2 expected 200 HIT-L1, got status=%d cache=%q", r2.StatusCode, r2.Header.Get("X-OmniGate-Cache"))
	}

	// 3. Paraphrased prompt -> L2 semantic cache hit (HIT-L2).
	r3 := postChat("Please tell me how to reset my account password")
	_, _ = io.Copy(io.Discard, r3.Body)
	r3.Body.Close()
	if r3.StatusCode != http.StatusOK || r3.Header.Get("X-OmniGate-Cache") != cache.StatusHitL2 {
		t.Fatalf("req 3 expected 200 HIT-L2, got status=%d cache=%q", r3.StatusCode, r3.Header.Get("X-OmniGate-Cache"))
	}

	// 4. 4th request exceeds RPM=3 -> 429 rate-limit rejection.
	r4 := postChat("Trigger 429")
	_, _ = io.Copy(io.Discard, r4.Body)
	r4.Body.Close()
	if r4.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("req 4 expected 429 Too Many Requests, got %d", r4.StatusCode)
	}

	// Scrape GET /metrics and verify ALL 9 Prometheus metric families and key labels.
	mReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, gwHTTP.URL+"/metrics", nil)
	mResp, err := client.Do(mReq)
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	metricsBodyBytes, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	if mResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from /metrics, got %d", mResp.StatusCode)
	}
	metricsText := string(metricsBodyBytes)

	requiredMetricChecks := []string{
		`omnigate_requests_total{cache="MISS",feature="checkout-assistant",model_alias="smart-fast",provider="anthropic-backup",status="200",tenant="tenant-acme"} 1`,
		`omnigate_requests_total{cache="HIT-L1",feature="checkout-assistant",model_alias="smart-fast",provider="cache",status="200",tenant="tenant-acme"} 1`,
		`omnigate_requests_total{cache="HIT-L2",feature="checkout-assistant",model_alias="smart-fast",provider="cache",status="200",tenant="tenant-acme"} 1`,
		`omnigate_requests_total{cache="BYPASS",feature="checkout-assistant",model_alias="smart-fast",provider="none",status="429",tenant="tenant-acme"} 1`,
		`omnigate_proxy_overhead_seconds_count 3`,
		`omnigate_ttft_seconds_count{model="claude-3-5-haiku-20241022",provider="anthropic-backup"} 1`,
		`omnigate_tokens_total{direction="input",feature="checkout-assistant",provider="anthropic-backup",tenant="tenant-acme"}`,
		`omnigate_tokens_total{direction="output",feature="checkout-assistant",provider="anthropic-backup",tenant="tenant-acme"}`,
		`omnigate_cost_usd_total{feature="checkout-assistant",provider="anthropic-backup",tenant="tenant-acme"}`,
		`omnigate_cache_savings_usd_total{tenant="tenant-acme",tier="HIT-L1"}`,
		`omnigate_cache_savings_usd_total{tenant="tenant-acme",tier="HIT-L2"}`,
		`omnigate_failovers_total{from_provider="openai-primary",reason="http_5xx",to_provider="anthropic-backup"} 1`,
		`omnigate_circuit_breaker_state{provider="openai-primary"} 0`,
		`omnigate_circuit_breaker_state{provider="anthropic-backup"} 0`,
		`omnigate_ratelimit_rejections_total{limit_type="rpm",tenant="tenant-acme"} 1`,
	}
	for _, want := range requiredMetricChecks {
		if !strings.Contains(metricsText, want) {
			t.Errorf("GET /metrics output missing expected metric line:\n  want: %s", want)
		}
	}

	// Verify GET /admin/circuit-breakers.
	cbReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, gwHTTP.URL+"/admin/circuit-breakers", nil)
	cbResp, err := client.Do(cbReq)
	if err != nil {
		t.Fatalf("GET /admin/circuit-breakers failed: %v", err)
	}
	var snaps []router.CircuitSnapshot
	if err := json.NewDecoder(cbResp.Body).Decode(&snaps); err != nil {
		cbResp.Body.Close()
		t.Fatalf("decode /admin/circuit-breakers: %v", err)
	}
	cbResp.Body.Close()
	if len(snaps) != 2 {
		t.Fatalf("expected 2 circuit breaker snapshots, got %d", len(snaps))
	}

	// Wait for the 50ms ledger ticker to flush all 4 events, then query GET /admin/finops/summary?window=24h.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, flushed, _, _ := ledgerWorker.Stats()
		if flushed >= 4 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	finReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, gwHTTP.URL+"/admin/finops/summary?window=24h", nil)
	finResp, err := client.Do(finReq)
	if err != nil {
		t.Fatalf("GET /admin/finops/summary failed: %v", err)
	}
	var summary finops.FinOpsSummary
	if err := json.NewDecoder(finResp.Body).Decode(&summary); err != nil {
		finResp.Body.Close()
		t.Fatalf("decode /admin/finops/summary: %v", err)
	}
	finResp.Body.Close()

	if summary.TotalRequests != 4 {
		t.Fatalf("expected 4 total ledger events, got %d", summary.TotalRequests)
	}
	if summary.CacheHitCount != 2 {
		t.Fatalf("expected 2 cache hits in FinOps summary, got %d", summary.CacheHitCount)
	}
	if summary.FailoverCount != 1 {
		t.Fatalf("expected 1 failover in FinOps summary, got %d", summary.FailoverCount)
	}
	if summary.TotalCostUSD <= 0 {
		t.Fatalf("expected positive TotalCostUSD, got %v", summary.TotalCostUSD)
	}
	if summary.CacheSavedUSD <= 0 {
		t.Fatalf("expected positive CacheSavedUSD, got %v", summary.CacheSavedUSD)
	}
}

func TestGrafanaDashboardJSONAndComposeMounts(t *testing.T) {
	dashPath := filepath.Join("..", "..", "deploy", "grafana", "dashboards", "omnigate.json")
	dashBytes, err := os.ReadFile(dashPath)
	if err != nil {
		t.Fatalf("read grafana dashboard %q: %v", dashPath, err)
	}

	var dash struct {
		UID    string `json:"uid"`
		Title  string `json:"title"`
		Panels []struct {
			ID      int    `json:"id"`
			Title   string `json:"title"`
			Targets []struct {
				Expr string `json:"expr"`
			} `json:"targets"`
		} `json:"panels"`
	}
	if err := json.Unmarshal(dashBytes, &dash); err != nil {
		t.Fatalf("invalid Grafana dashboard JSON: %v", err)
	}
	if dash.UID == "" || dash.Title == "" || len(dash.Panels) < 8 {
		t.Fatalf("unexpected dashboard structure: uid=%q title=%q panels=%d", dash.UID, dash.Title, len(dash.Panels))
	}

	dashStr := string(dashBytes)
	expectedQueries := []string{
		"omnigate_requests_total",
		"omnigate_proxy_overhead_seconds_bucket",
		"omnigate_ttft_seconds_bucket",
		"omnigate_circuit_breaker_state",
		"omnigate_failovers_total",
		"omnigate_cache_savings_usd_total",
		"omnigate_cost_usd_total",
		"omnigate_ratelimit_rejections_total",
		"omnigate_tokens_total",
	}
	for _, metric := range expectedQueries {
		if !strings.Contains(dashStr, metric) {
			t.Errorf("grafana dashboard missing query referencing %q", metric)
		}
	}

	composePath := filepath.Join("..", "..", "docker-compose.yml")
	composeBytes, err := os.ReadFile(composePath)
	if err != nil {
		t.Fatalf("read docker-compose.yml: %v", err)
	}
	composeStr := string(composeBytes)
	for _, mount := range []string{
		"./deploy/prometheus.yml:/etc/prometheus/prometheus.yml:ro",
		"./deploy/grafana/provisioning:/etc/grafana/provisioning:ro",
		"./deploy/grafana/dashboards:/var/lib/grafana/dashboards:ro",
	} {
		if !strings.Contains(composeStr, mount) {
			t.Errorf("docker-compose.yml missing mount %q", mount)
		}
	}
}
