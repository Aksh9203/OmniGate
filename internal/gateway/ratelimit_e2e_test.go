package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/gateway"
	"github.com/Aksh9203/omnigate/internal/mockupstream"
	"github.com/Aksh9203/omnigate/internal/openai"
	"github.com/Aksh9203/omnigate/internal/provider"
	"github.com/Aksh9203/omnigate/internal/ratelimit"
)

func newRateLimitedTestStack(t *testing.T, tenant config.TenantConfig) (*httptest.Server, *http.Client, *ratelimit.Limiter) {
	t.Helper()

	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{
		Addr:     mr.Addr(),
		PoolSize: 64,
	})
	t.Cleanup(func() { _ = rdb.Close() })

	mockSrv := mockupstream.NewServer(mockupstream.ChaosConfig{
		TTFTMs:            2,
		TokenDelayMs:      1,
		TokensPerResponse: 6,
	})
	mockHTTP := httptest.NewServer(mockSrv.Handler())

	failOpen := false
	rlCfg := config.RateLimitConfig{
		Enabled:                 true,
		FailOpenOnRedisError:    &failOpen,
		DefaultMaxTokensReserve: 100,
		KeyPrefix:               "rl",
		KeyTTL:                  2 * time.Minute,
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
		Tenants: []config.TenantConfig{tenant},
	}

	limiter := ratelimit.NewLimiter(rdb, rlCfg, ratelimit.RealClock{})
	gw, err := gateway.New(cfg, gateway.WithRateLimiter(limiter))
	if err != nil {
		mockHTTP.Close()
		t.Fatalf("gateway.New failed: %v", err)
	}
	gwHTTP := httptest.NewServer(gw.Handler())

	tr := provider.NewTransport(cfg.Transport)
	client := provider.NewHTTPClient(tr)

	t.Cleanup(func() {
		tr.CloseIdleConnections()
		gwHTTP.Close()
		gw.Close()
		mockHTTP.Close()
	})

	return gwHTTP, client, limiter
}

func TestE2ERateLimitConcurrency50HTTPRequestsRPM10(t *testing.T) {
	tenant := config.TenantConfig{
		ID:       "tenant-http-burst",
		Name:     "Burst Corp",
		APIKey:   "burst-key",
		Tier:     "free",
		RPMLimit: 10,
		TPMLimit: 500000,
	}
	gwHTTP, client, _ := newRateLimitedTestStack(t, tenant)

	payload, _ := json.Marshal(openai.ChatCompletionRequest{
		Model:    "smart-fast",
		Messages: []openai.Message{{Role: "user", Content: openai.StringContent("burst")}},
		Stream:   false,
	})

	const workers = 50
	start := make(chan struct{})
	var (
		wg          sync.WaitGroup
		okCount     atomic.Int64
		limited429  atomic.Int64
		unexpected  atomic.Int64
		missingHdrs atomic.Int64
	)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, gwHTTP.URL+"/v1/chat/completions", bytes.NewReader(payload))
			req.Header.Set("Authorization", "Bearer burst-key")
			req.Header.Set("Content-Type", "application/json")

			resp, err := client.Do(req)
			if err != nil {
				unexpected.Add(1)
				return
			}
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, resp.Body)

			if resp.Header.Get("X-RateLimit-Limit-Requests") == "" ||
				resp.Header.Get("X-RateLimit-Remaining-Requests") == "" ||
				resp.Header.Get("X-RateLimit-Remaining-Tokens") == "" {
				missingHdrs.Add(1)
			}

			switch resp.StatusCode {
			case http.StatusOK:
				okCount.Add(1)
			case http.StatusTooManyRequests:
				if resp.Header.Get("Retry-After") == "" {
					missingHdrs.Add(1)
				}
				limited429.Add(1)
			default:
				unexpected.Add(1)
			}
		}()
	}

	close(start)
	wg.Wait()

	if unexpected.Load() != 0 {
		t.Fatalf("got %d unexpected status/errors", unexpected.Load())
	}
	if missingHdrs.Load() != 0 {
		t.Fatalf("missing required X-RateLimit-* or Retry-After headers on %d responses", missingHdrs.Load())
	}
	if okCount.Load() != 10 {
		t.Fatalf("expected EXACTLY 10 HTTP 200 responses, got %d", okCount.Load())
	}
	if limited429.Load() != 40 {
		t.Fatalf("expected EXACTLY 40 HTTP 429 responses, got %d", limited429.Load())
	}
}

func TestE2ERateLimitPostStreamReconciliationRefundsTokens(t *testing.T) {
	// Tenant TPM=500. Each request reserves max_tokens=400 (+ ~3 prompt tokens = 403).
	// Without post-stream reconciliation, a 2nd request would immediately fail with 429 (97 < 403).
	// With reconciliation, actual usage (~16 tokens) refunds ~387 tokens so the 2nd request succeeds!
	tenant := config.TenantConfig{
		ID:       "tenant-stream-refund",
		Name:     "Stream Refund",
		APIKey:   "refund-key",
		Tier:     "pro",
		RPMLimit: 60,
		TPMLimit: 500,
	}
	gwHTTP, client, _ := newRateLimitedTestStack(t, tenant)

	maxTok := 400
	sendStreamReq := func() *http.Response {
		payload, _ := json.Marshal(openai.ChatCompletionRequest{
			Model:     "smart-fast",
			Messages:  []openai.Message{{Role: "user", Content: openai.StringContent("short prompt")}},
			MaxTokens: &maxTok,
			Stream:    true,
		})
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, gwHTTP.URL+"/v1/chat/completions", bytes.NewReader(payload))
		req.Header.Set("Authorization", "Bearer refund-key")
		req.Header.Set("Content-Type", "application/json")

		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("stream request failed: %v", err)
		}
		return resp
	}

	// Request 1: reserves ~403 of 500 TPM, streams ~16 actual tokens, refunds ~387 tokens on completion.
	resp1 := sendStreamReq()
	if resp1.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp1.Body)
		resp1.Body.Close()
		t.Fatalf("req 1 expected 200 OK, got %d: %s", resp1.StatusCode, body)
	}
	if got := resp1.Header.Get("X-RateLimit-Limit-Tokens"); got != "500" {
		t.Fatalf("expected X-RateLimit-Limit-Tokens=500, got %q", got)
	}
	_, usage1, sawDone1 := readFullSSEStream(t, resp1.Body)
	resp1.Body.Close()
	if !sawDone1 || usage1 == nil || usage1.TotalTokens <= 0 {
		t.Fatalf("req 1 expected completed stream with usage, sawDone=%v usage=%+v", sawDone1, usage1)
	}

	// Brief yield so server defer reconciliation finishes before immediate 2nd request.
	time.Sleep(25 * time.Millisecond)

	// Request 2: reserves ~403 again — ONLY possible because post-stream reconciliation refunded req 1's unused tokens!
	resp2 := sendStreamReq()
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp2.Body)
		t.Fatalf("req 2 expected 200 OK after post-stream token refund, got %d: %s", resp2.StatusCode, body)
	}
	_, _, sawDone2 := readFullSSEStream(t, resp2.Body)
	if !sawDone2 {
		t.Fatal("req 2 expected [DONE]")
	}
}
