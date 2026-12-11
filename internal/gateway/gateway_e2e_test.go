package gateway_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/gateway"
	"github.com/Aksh9203/omnigate/internal/mockupstream"
	"github.com/Aksh9203/omnigate/internal/openai"
	"github.com/Aksh9203/omnigate/internal/provider"
)

type testStack struct {
	mock      *mockupstream.Server
	mockHTTP  *httptest.Server
	gw        *gateway.Gateway
	gwHTTP    *httptest.Server
	client    *http.Client
	transport *http.Transport
}

func newTestStack(t *testing.T, initialChaos mockupstream.ChaosConfig) *testStack {
	t.Helper()

	mockSrv := mockupstream.NewServer(initialChaos)
	mockHTTP := httptest.NewServer(mockSrv.Handler())

	cfg := &config.Config{
		Transport: config.TransportConfig{
			MaxIdleConns:          512,
			MaxIdleConnsPerHost:   128,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: 10 * time.Second,
			DialTimeout:           2 * time.Second,
			TLSHandshakeTimeout:   5 * time.Second,
		},
		Providers: map[string]config.ProviderConfig{
			"openai-mock": {
				Type:    config.ProviderTypeOpenAI,
				BaseURL: mockHTTP.URL,
				APIKey:  "mock-openai-key",
				Timeout: 15 * time.Second,
			},
			"anthropic-mock": {
				Type:             config.ProviderTypeAnthropic,
				BaseURL:          mockHTTP.URL,
				APIKey:           "mock-anthropic-key",
				AnthropicVersion: "2023-06-01",
				Timeout:          15 * time.Second,
			},
		},
		Models: map[string]config.ModelRoute{
			"smart-fast": {
				Targets: []config.RouteTarget{
					{Provider: "openai-mock", Model: "gpt-4o-mini", Priority: 1, TTFTTimeout: 2 * time.Second},
				},
			},
			"claude-fast": {
				Targets: []config.RouteTarget{
					{Provider: "anthropic-mock", Model: "claude-3-5-haiku-20241022", Priority: 1, TTFTTimeout: 2 * time.Second},
				},
			},
		},
		Tenants: []config.TenantConfig{
			{ID: "tenant-acme", Name: "Acme", APIKey: "tenant-acme-key", Tier: "pro"},
		},
	}

	gw, err := gateway.New(cfg)
	if err != nil {
		mockHTTP.Close()
		t.Fatalf("gateway.New failed: %v", err)
	}
	gwHTTP := httptest.NewServer(gw.Handler())

	clientTr := provider.NewTransport(cfg.Transport)
	client := provider.NewHTTPClient(clientTr)

	stack := &testStack{
		mock:      mockSrv,
		mockHTTP:  mockHTTP,
		gw:        gw,
		gwHTTP:    gwHTTP,
		client:    client,
		transport: clientTr,
	}
	t.Cleanup(func() {
		clientTr.CloseIdleConnections()
		gwHTTP.Close()
		gw.Close()
		mockHTTP.Close()
	})
	return stack
}

func TestE2EHealthAndAuth(t *testing.T) {
	stack := newTestStack(t, mockupstream.DefaultChaosConfig())

	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, stack.gwHTTP.URL+"/healthz", nil)
	resp, err := stack.client.Do(req)
	if err != nil {
		t.Fatalf("GET /healthz failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", resp.StatusCode)
	}

	// Missing API key must return 401.
	badReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, stack.gwHTTP.URL+"/v1/chat/completions", strings.NewReader(`{"model":"smart-fast","messages":[{"role":"user","content":"hi"}]}`))
	badResp, err := stack.client.Do(badReq)
	if err != nil {
		t.Fatalf("unauthorized request failed: %v", err)
	}
	defer badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for missing API key, got %d", badResp.StatusCode)
	}
}

func TestE2ENonStreamingOpenAIAndAnthropic(t *testing.T) {
	stack := newTestStack(t, mockupstream.ChaosConfig{
		TTFTMs:            5,
		TokenDelayMs:      1,
		TokensPerResponse: 6,
	})

	cases := []struct {
		name             string
		modelAlias       string
		expectedProvider string
		expectedSubstr   string
	}{
		{
			name:             "OpenAI route",
			modelAlias:       "smart-fast",
			expectedProvider: "openai-mock",
			expectedSubstr:   "openai:gpt-4o-mini",
		},
		{
			name:             "Anthropic route",
			modelAlias:       "claude-fast",
			expectedProvider: "anthropic-mock",
			expectedSubstr:   "anthropic:claude-3-5-haiku-20241022",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payload, _ := json.Marshal(openai.ChatCompletionRequest{
				Model: tc.modelAlias,
				Messages: []openai.Message{
					{Role: "system", Content: openai.StringContent("You are a test assistant.")},
					{Role: "user", Content: openai.StringContent("Hello OmniGate")},
				},
				Stream: false,
			})

			req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, stack.gwHTTP.URL+"/v1/chat/completions", bytes.NewReader(payload))
			req.Header.Set("Authorization", "Bearer tenant-acme-key")
			req.Header.Set("Content-Type", "application/json")

			resp, err := stack.client.Do(req)
			if err != nil {
				t.Fatalf("POST /v1/chat/completions failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(resp.Body)
				t.Fatalf("expected 200 OK, got %d: %s", resp.StatusCode, body)
			}
			if got := resp.Header.Get("X-OmniGate-Provider"); got != tc.expectedProvider {
				t.Fatalf("expected X-OmniGate-Provider=%q, got %q", tc.expectedProvider, got)
			}

			var out openai.ChatCompletionResponse
			if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if len(out.Choices) != 1 {
				t.Fatalf("expected 1 choice, got %d", len(out.Choices))
			}
			text := out.Choices[0].Message.Content.Text()
			if !strings.Contains(text, tc.expectedSubstr) {
				t.Fatalf("expected content to contain %q, got %q", tc.expectedSubstr, text)
			}
			if out.Usage == nil || out.Usage.PromptTokens <= 0 || out.Usage.CompletionTokens != 6 || out.Usage.TotalTokens != out.Usage.PromptTokens+out.Usage.CompletionTokens {
				t.Fatalf("unexpected usage: %+v", out.Usage)
			}
		})
	}
}

func TestE2EStreamingOpenAIAndAnthropic(t *testing.T) {
	stack := newTestStack(t, mockupstream.ChaosConfig{
		TTFTMs:            5,
		TokenDelayMs:      2,
		TokensPerResponse: 7,
	})

	cases := []struct {
		name             string
		modelAlias       string
		expectedProvider string
		expectedSubstr   string
	}{
		{
			name:             "OpenAI SSE stream",
			modelAlias:       "smart-fast",
			expectedProvider: "openai-mock",
			expectedSubstr:   "openai:gpt-4o-mini",
		},
		{
			name:             "Anthropic translated SSE stream",
			modelAlias:       "claude-fast",
			expectedProvider: "anthropic-mock",
			expectedSubstr:   "anthropic:claude-3-5-haiku-20241022",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payload, _ := json.Marshal(openai.ChatCompletionRequest{
				Model: tc.modelAlias,
				Messages: []openai.Message{
					{Role: "system", Content: openai.StringContent("Stream cleanly.")},
					{Role: "user", Content: openai.StringContent("Stream me tokens")},
				},
				Stream: true,
			})

			req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, stack.gwHTTP.URL+"/v1/chat/completions", bytes.NewReader(payload))
			req.Header.Set("Authorization", "Bearer tenant-acme-key")
			req.Header.Set("Content-Type", "application/json")

			resp, err := stack.client.Do(req)
			if err != nil {
				t.Fatalf("streaming request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(resp.Body)
				t.Fatalf("expected 200 OK, got %d: %s", resp.StatusCode, body)
			}
			if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
				t.Fatalf("expected text/event-stream content-type, got %q", ct)
			}
			if got := resp.Header.Get("X-OmniGate-Provider"); got != tc.expectedProvider {
				t.Fatalf("expected X-OmniGate-Provider=%q, got %q", tc.expectedProvider, got)
			}

			var text strings.Builder
			var finalUsage *openai.Usage
			var sawDone bool
			var sawFinishReason string

			reader := bufio.NewReader(resp.Body)
			for {
				line, err := reader.ReadString('\n')
				if len(line) > 0 {
					trimmed := strings.TrimSpace(line)
					if strings.HasPrefix(trimmed, "data:") {
						data := strings.TrimSpace(strings.TrimPrefix(trimmed, "data:"))
						if data == "[DONE]" {
							sawDone = true
							break
						}
						var chunk openai.ChatCompletionChunk
						if uErr := json.Unmarshal([]byte(data), &chunk); uErr != nil {
							t.Fatalf("invalid SSE chunk JSON %q: %v", data, uErr)
						}
						for _, ch := range chunk.Choices {
							if ch.Delta.Content != nil {
								text.WriteString(*ch.Delta.Content)
							}
							if ch.FinishReason != nil {
								sawFinishReason = *ch.FinishReason
							}
						}
						if chunk.Usage != nil {
							u := *chunk.Usage
							finalUsage = &u
						}
					}
				}
				if err != nil {
					if errors.Is(err, io.EOF) {
						break
					}
					t.Fatalf("read SSE stream failed: %v", err)
				}
			}

			if !sawDone {
				t.Fatal("expected stream to terminate with data: [DONE]")
			}
			if !strings.Contains(text.String(), tc.expectedSubstr) {
				t.Fatalf("expected streamed text to contain %q, got %q", tc.expectedSubstr, text.String())
			}
			if sawFinishReason != "stop" {
				t.Fatalf("expected finish_reason='stop', got %q", sawFinishReason)
			}
			if finalUsage == nil || finalUsage.PromptTokens <= 0 || finalUsage.CompletionTokens != 7 || finalUsage.TotalTokens != finalUsage.PromptTokens+finalUsage.CompletionTokens {
				t.Fatalf("unexpected final SSE usage: %+v", finalUsage)
			}
		})
	}

	// Verify OpenAI adapter automatically injected stream_options.include_usage=true.
	if stack.mock.Stats().IncludeUsageSeen < 1 {
		t.Fatalf("expected mock upstream to observe stream_options.include_usage=true")
	}
}

func TestE2EMidStreamContextCancellationNoLeaks(t *testing.T) {
	stack := newTestStack(t, mockupstream.ChaosConfig{
		TTFTMs:            5,
		TokenDelayMs:      60,
		TokensPerResponse: 100, // ~6s total if NOT canceled
	})

	// Warm up runtime and capture baseline goroutine count.
	runtime.GC()
	time.Sleep(30 * time.Millisecond)
	baselineGoroutines := runtime.NumGoroutine()

	routes := []string{"smart-fast", "claude-fast"}
	for _, alias := range routes {
		t.Run("cancel_"+alias, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			payload, _ := json.Marshal(openai.ChatCompletionRequest{
				Model:    alias,
				Messages: []openai.Message{{Role: "user", Content: openai.StringContent("stream long response")}},
				Stream:   true,
			})

			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, stack.gwHTTP.URL+"/v1/chat/completions", bytes.NewReader(payload))
			req.Header.Set("Authorization", "Bearer tenant-acme-key")
			req.Header.Set("Content-Type", "application/json")

			resp, err := stack.client.Do(req)
			if err != nil {
				t.Fatalf("streaming request failed: %v", err)
			}
			defer resp.Body.Close()

			reader := bufio.NewReader(resp.Body)
			chunksRead := 0
			for chunksRead < 2 {
				line, err := reader.ReadString('\n')
				if err != nil {
					t.Fatalf("failed before reading 2 chunks: %v", err)
				}
				if strings.HasPrefix(strings.TrimSpace(line), "data:") {
					chunksRead++
				}
			}

			// Cancel client context mid-stream and close client body.
			cancelStart := time.Now()
			cancel()
			_ = resp.Body.Close()

			// Upstream active stream MUST terminate rapidly (well under 1s, not 6s!).
			deadline := time.Now().Add(1500 * time.Millisecond)
			for time.Now().Before(deadline) {
				if stack.mock.Stats().ActiveStreams == 0 {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}

			stats := stack.mock.Stats()
			if stats.ActiveStreams != 0 {
				t.Fatalf("upstream stream leaked: active_streams=%d after %s", stats.ActiveStreams, time.Since(cancelStart))
			}
			if stats.CanceledStreams == 0 {
				t.Fatalf("expected mock upstream to record canceled stream, stats=%+v", stats)
			}
		})
	}

	// Close idle keep-alive connections and verify no goroutines leaked.
	stack.transport.CloseIdleConnections()
	stack.gw.Close()

	var finalGoroutines int
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		runtime.GC()
		finalGoroutines = runtime.NumGoroutine()
		if finalGoroutines <= baselineGoroutines+2 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if finalGoroutines > baselineGoroutines+2 {
		t.Fatalf("possible goroutine leak after mid-stream cancellations: baseline=%d final=%d", baselineGoroutines, finalGoroutines)
	}
}

func TestE2EChaosAdmin429PropagationAndConcurrency(t *testing.T) {
	stack := newTestStack(t, mockupstream.DefaultChaosConfig())

	// Enable 100% 429 injection via POST /admin/chaos.
	chaosBody := strings.NewReader(`{"error_429_rate": 1.0, "error_503_rate": 0.0}`)
	adminReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, stack.mockHTTP.URL+"/admin/chaos", chaosBody)
	adminResp, err := stack.client.Do(adminReq)
	if err != nil {
		t.Fatalf("POST /admin/chaos failed: %v", err)
	}
	adminResp.Body.Close()
	if adminResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from /admin/chaos, got %d", adminResp.StatusCode)
	}

	reqBody := `{"model":"smart-fast","messages":[{"role":"user","content":"test 429"}]}`
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, stack.gwHTTP.URL+"/v1/chat/completions", strings.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer tenant-acme-key")
	resp, err := stack.client.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429 Too Many Requests, got %d", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Fatalf("expected Retry-After header on 429 response")
	}

	// Reset chaos to 0% errors and run concurrent mixed OpenAI/Anthropic requests.
	resetReq, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, stack.mockHTTP.URL+"/admin/chaos",
		strings.NewReader(`{"error_429_rate": 0.0, "error_503_rate": 0.0, "ttft_ms": 2, "token_delay_ms": 1, "tokens_per_response": 4}`))
	resetResp, err := stack.client.Do(resetReq)
	if err != nil {
		t.Fatalf("reset /admin/chaos failed: %v", err)
	}
	resetResp.Body.Close()

	const workers = 16
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			model := "smart-fast"
			if idx%2 == 1 {
				model = "claude-fast"
			}
			stream := idx%3 == 0
			payload, _ := json.Marshal(openai.ChatCompletionRequest{
				Model:    model,
				Messages: []openai.Message{{Role: "user", Content: openai.StringContent("concurrent test")}},
				Stream:   stream,
			})
			r, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, stack.gwHTTP.URL+"/v1/chat/completions", bytes.NewReader(payload))
			r.Header.Set("Authorization", "Bearer tenant-acme-key")
			res, err := stack.client.Do(r)
			if err != nil {
				errCh <- err
				return
			}
			defer res.Body.Close()
			_, _ = io.Copy(io.Discard, res.Body)
			if res.StatusCode != http.StatusOK {
				errCh <- errors.New("unexpected non-200 status in concurrent test")
			}
		}(i)
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent request error: %v", err)
	}
}
