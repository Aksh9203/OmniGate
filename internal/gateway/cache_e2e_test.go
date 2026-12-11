package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/Aksh9203/omnigate/internal/cache"
	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/gateway"
	"github.com/Aksh9203/omnigate/internal/mockupstream"
	"github.com/Aksh9203/omnigate/internal/openai"
	"github.com/Aksh9203/omnigate/internal/provider"
)

func TestE2ETwoTierCacheStreamingIsolationAndBypass(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	mockSrv := mockupstream.NewServer(mockupstream.ChaosConfig{
		TTFTMs:            2,
		TokenDelayMs:      1,
		TokensPerResponse: 6,
	})
	mockHTTP := httptest.NewServer(mockSrv.Handler())

	l1On, l2On := true, true
	maxTemp := 0.2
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
		Cache: cacheCfg,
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
			{ID: "tenant-alpha", Name: "Alpha", APIKey: "alpha-key", Tier: "pro"},
			{ID: "tenant-beta", Name: "Beta", APIKey: "beta-key", Tier: "pro"},
		},
	}

	cacheMgr := cache.NewManager(
		cacheCfg,
		cache.NewRedisExactCache(rdb, cacheCfg.L1KeyPrefix),
		cache.NewMemorySemanticStore(),
		cache.NewMockEmbedder(384),
	)

	gw, err := gateway.New(cfg, gateway.WithCache(cacheMgr))
	if err != nil {
		mockHTTP.Close()
		cacheMgr.Close()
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

	doStream := func(apiKey, prompt string, temp *float64, extraHeaders map[string]string) (http.Header, string) {
		reqObj := openai.ChatCompletionRequest{
			Model: "smart-fast",
			Messages: []openai.Message{
				{Role: "system", Content: openai.StringContent("You are checkout assistant.")},
				{Role: "user", Content: openai.StringContent(prompt)},
			},
			Temperature: temp,
			Stream:      true,
		}
		payload, _ := json.Marshal(reqObj)
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, gwHTTP.URL+"/v1/chat/completions", bytes.NewReader(payload))
		req.Header.Set("Authorization", "Bearer "+apiKey)
		req.Header.Set("Content-Type", "application/json")
		for k, v := range extraHeaders {
			req.Header.Set(k, v)
		}

		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("streaming request failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("expected 200 OK, got %d: %s", resp.StatusCode, body)
		}
		text, _, sawDone := readFullSSEStream(t, resp.Body)
		if !sawDone {
			t.Fatal("expected SSE stream ending with data: [DONE]")
		}
		return resp.Header.Clone(), text
	}

	// 1. Cold streaming request for Tenant Alpha -> MISS, populates L1 + L2 asynchronously.
	h1, text1 := doStream("alpha-key", "How do I reset my account password?", nil, nil)
	if got := h1.Get("X-OmniGate-Cache"); got != cache.StatusMiss {
		t.Fatalf("req 1: expected X-OmniGate-Cache=MISS, got %q", got)
	}
	if mockSrv.Stats().TotalRequests != 1 {
		t.Fatalf("req 1: expected 1 upstream call, got %d", mockSrv.Stats().TotalRequests)
	}
	if !cacheMgr.WaitIdle(2 * time.Second) {
		t.Fatal("timed out waiting for async cache write-back")
	}

	// 2. Identical streaming request for Tenant Alpha -> HIT-L1, 0 new upstream calls!
	h2, text2 := doStream("alpha-key", "How do I reset my account password?", nil, nil)
	if got := h2.Get("X-OmniGate-Cache"); got != cache.StatusHitL1 {
		t.Fatalf("req 2: expected X-OmniGate-Cache=HIT-L1, got %q", got)
	}
	if text2 != text1 {
		t.Fatalf("req 2: expected replayed text %q, got %q", text1, text2)
	}
	if mockSrv.Stats().TotalRequests != 1 {
		t.Fatalf("req 2: L1 cache hit must not call upstream (calls=%d)", mockSrv.Stats().TotalRequests)
	}

	// 3. Paraphrased streaming request for Tenant Alpha -> HIT-L2 with similarity >= 0.95, 0 new upstream calls!
	h3, text3 := doStream("alpha-key", "Please tell me how to reset my account password", nil, map[string]string{
		"X-Cache-Mode": "semantic",
	})
	if got := h3.Get("X-OmniGate-Cache"); got != cache.StatusHitL2 {
		t.Fatalf("req 3: expected X-OmniGate-Cache=HIT-L2, got %q", got)
	}
	simStr := h3.Get("X-OmniGate-Cache-Similarity")
	sim, err := strconv.ParseFloat(simStr, 64)
	if err != nil || sim < 0.95 {
		t.Fatalf("req 3: expected X-OmniGate-Cache-Similarity >= 0.95, got %q", simStr)
	}
	if text3 != text1 {
		t.Fatalf("req 3: expected replayed L2 text %q, got %q", text1, text3)
	}
	if mockSrv.Stats().TotalRequests != 1 {
		t.Fatalf("req 3: L2 cache hit must not call upstream (calls=%d)", mockSrv.Stats().TotalRequests)
	}

	// 4. Tenant Isolation: Tenant Beta sends EXACT SAME prompt -> MUST BE MISS and call upstream!
	h4, _ := doStream("beta-key", "How do I reset my account password?", nil, nil)
	if got := h4.Get("X-OmniGate-Cache"); got != cache.StatusMiss {
		t.Fatalf("req 4: TENANT LEAK! expected MISS for tenant-beta, got %q", got)
	}
	if mockSrv.Stats().TotalRequests != 2 {
		t.Fatalf("req 4: expected upstream call #2 for tenant-beta, got %d", mockSrv.Stats().TotalRequests)
	}

	// 5. High temperature (0.9) bypasses cache cleanly.
	highTemp := 0.9
	h5, _ := doStream("alpha-key", "How do I reset my account password?", &highTemp, nil)
	if got := h5.Get("X-OmniGate-Cache"); got != cache.StatusBypass {
		t.Fatalf("req 5: expected BYPASS for temperature=0.9, got %q", got)
	}
	if mockSrv.Stats().TotalRequests != 3 {
		t.Fatalf("req 5: expected upstream call #3 on temperature bypass, got %d", mockSrv.Stats().TotalRequests)
	}

	// 6. X-Cache-Control: no-cache bypasses cache cleanly.
	h6, _ := doStream("alpha-key", "How do I reset my account password?", nil, map[string]string{
		"X-Cache-Control": "no-cache",
	})
	if got := h6.Get("X-OmniGate-Cache"); got != cache.StatusBypass {
		t.Fatalf("req 6: expected BYPASS for X-Cache-Control: no-cache, got %q", got)
	}
	if !strings.HasPrefix(h6.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("req 6: expected text/event-stream, got %q", h6.Get("Content-Type"))
	}
}
