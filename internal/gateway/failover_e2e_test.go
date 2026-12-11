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
	"strings"
	"testing"
	"time"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/gateway"
	"github.com/Aksh9203/omnigate/internal/mockupstream"
	"github.com/Aksh9203/omnigate/internal/openai"
	"github.com/Aksh9203/omnigate/internal/provider"
	"github.com/Aksh9203/omnigate/internal/router"
)

type failoverTestStack struct {
	primaryMock *mockupstream.Server
	backupMock  *mockupstream.Server
	primaryHTTP *httptest.Server
	backupHTTP  *httptest.Server
	gw          *gateway.Gateway
	gwHTTP      *httptest.Server
	client      *http.Client
	transport   *http.Transport
}

func newFailoverTestStack(
	t *testing.T,
	primaryChaos mockupstream.ChaosConfig,
	backupChaos mockupstream.ChaosConfig,
	primaryTTFTTimeout time.Duration,
	cbCfg config.CircuitBreakerConfig,
) *failoverTestStack {
	t.Helper()

	primaryMock := mockupstream.NewServer(primaryChaos)
	primaryHTTP := httptest.NewServer(primaryMock.Handler())

	backupMock := mockupstream.NewServer(backupChaos)
	backupHTTP := httptest.NewServer(backupMock.Handler())

	cfg := &config.Config{
		Transport: config.TransportConfig{
			MaxIdleConns:          512,
			MaxIdleConnsPerHost:   128,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: 10 * time.Second,
			DialTimeout:           2 * time.Second,
			TLSHandshakeTimeout:   5 * time.Second,
		},
		CircuitBreaker: cbCfg,
		Providers: map[string]config.ProviderConfig{
			"openai-primary": {
				Type:    config.ProviderTypeOpenAI,
				BaseURL: primaryHTTP.URL,
				APIKey:  "mock-openai-key",
				Timeout: 15 * time.Second,
			},
			"anthropic-backup": {
				Type:             config.ProviderTypeAnthropic,
				BaseURL:          backupHTTP.URL,
				APIKey:           "mock-anthropic-key",
				AnthropicVersion: "2023-06-01",
				Timeout:          15 * time.Second,
			},
		},
		Models: map[string]config.ModelRoute{
			"smart-fast": {
				Targets: []config.RouteTarget{
					{
						Provider:    "openai-primary",
						Model:       "gpt-4o-mini",
						Priority:    1,
						TTFTTimeout: primaryTTFTTimeout,
					},
					{
						Provider:    "anthropic-backup",
						Model:       "claude-3-5-haiku-20241022",
						Priority:    2,
						TTFTTimeout: 2 * time.Second,
					},
				},
			},
		},
		Tenants: []config.TenantConfig{
			{ID: "tenant-acme", Name: "Acme", APIKey: "tenant-acme-key", Tier: "pro"},
		},
	}

	gw, err := gateway.New(cfg)
	if err != nil {
		primaryHTTP.Close()
		backupHTTP.Close()
		t.Fatalf("gateway.New failed: %v", err)
	}
	gwHTTP := httptest.NewServer(gw.Handler())

	clientTr := provider.NewTransport(cfg.Transport)
	client := provider.NewHTTPClient(clientTr)

	stack := &failoverTestStack{
		primaryMock: primaryMock,
		backupMock:  backupMock,
		primaryHTTP: primaryHTTP,
		backupHTTP:  backupHTTP,
		gw:          gw,
		gwHTTP:      gwHTTP,
		client:      client,
		transport:   clientTr,
	}
	t.Cleanup(func() {
		clientTr.CloseIdleConnections()
		gwHTTP.Close()
		gw.Close()
		primaryHTTP.Close()
		backupHTTP.Close()
	})
	return stack
}

func readFullSSEStream(t *testing.T, body io.Reader) (text string, usage *openai.Usage, sawDone bool) {
	t.Helper()
	var sb strings.Builder
	reader := bufio.NewReader(body)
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
					t.Fatalf("invalid SSE JSON chunk %q: %v", data, uErr)
				}
				for _, ch := range chunk.Choices {
					if ch.Delta.Content != nil {
						sb.WriteString(*ch.Delta.Content)
					}
				}
				if chunk.Usage != nil {
					u := *chunk.Usage
					usage = &u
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
	return sb.String(), usage, sawDone
}

func TestE2EFailover503OpenAIToAnthropicStreaming(t *testing.T) {
	stack := newFailoverTestStack(
		t,
		mockupstream.ChaosConfig{
			Error503Rate:      1.0, // 100% 503 on Primary OpenAI
			TTFTMs:            2,
			TokenDelayMs:      1,
			TokensPerResponse: 6,
		},
		mockupstream.ChaosConfig{
			Error503Rate:      0.0, // Healthy Backup Anthropic
			TTFTMs:            2,
			TokenDelayMs:      1,
			TokensPerResponse: 6,
		},
		500*time.Millisecond,
		config.CircuitBreakerConfig{
			Window:         30 * time.Second,
			BucketDuration: 1 * time.Second,
			MinSamples:     3,
			MaxErrorRate:   0.30,
			TTFTSLO:        500 * time.Millisecond,
			MaxSlowRate:    0.50,
			OpenCooldown:   15 * time.Second,
			ProbeRequests:  3,
		},
	)

	payload, _ := json.Marshal(openai.ChatCompletionRequest{
		Model: "smart-fast",
		Messages: []openai.Message{
			{Role: "system", Content: openai.StringContent("Failover transparently.")},
			{Role: "user", Content: openai.StringContent("Hello across providers")},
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
		t.Fatalf("expected 200 OK via Backup Anthropic, got %d: %s", resp.StatusCode, body)
	}
	if got := resp.Header.Get("X-OmniGate-Provider"); got != "anthropic-backup" {
		t.Fatalf("expected X-OmniGate-Provider=anthropic-backup, got %q", got)
	}
	if got := resp.Header.Get("X-OmniGate-Failover-Count"); got != "1" {
		t.Fatalf("expected X-OmniGate-Failover-Count=1, got %q", got)
	}
	if got := resp.Header.Get("X-OmniGate-TTFT-Ms"); got == "" {
		t.Fatal("expected X-OmniGate-TTFT-Ms header to be set")
	}

	text, usage, sawDone := readFullSSEStream(t, resp.Body)
	if !sawDone {
		t.Fatal("expected stream to end with data: [DONE]")
	}
	if !strings.Contains(text, "anthropic:claude-3-5-haiku-20241022") {
		t.Fatalf("expected translated Anthropic output, got %q", text)
	}
	if usage == nil || usage.PromptTokens <= 0 || usage.CompletionTokens != 6 || usage.TotalTokens != usage.PromptTokens+usage.CompletionTokens {
		t.Fatalf("expected complete translated Anthropic usage chunk, got %+v", usage)
	}
	if stack.primaryMock.Stats().Errors503 != 1 {
		t.Fatalf("expected 1 503 attempt recorded on primary mock, got %+v", stack.primaryMock.Stats())
	}
}

func TestE2EFailoverTTFTTimeoutTripsCircuitAndRoutesDirectly(t *testing.T) {
	stack := newFailoverTestStack(
		t,
		mockupstream.ChaosConfig{
			TTFTMs:            2500, // Stalls 2500ms, far exceeding 500ms TTFT deadline
			TokenDelayMs:      5,
			TokensPerResponse: 6,
		},
		mockupstream.ChaosConfig{
			TTFTMs:            2, // Fast healthy Backup Anthropic
			TokenDelayMs:      1,
			TokensPerResponse: 6,
		},
		500*time.Millisecond,
		config.CircuitBreakerConfig{
			Window:         30 * time.Second,
			BucketDuration: 1 * time.Second,
			MinSamples:     2, // Trip after 2 consecutive TTFT timeouts
			MaxErrorRate:   0.30,
			TTFTSLO:        500 * time.Millisecond,
			MaxSlowRate:    0.50,
			OpenCooldown:   15 * time.Second,
			ProbeRequests:  3,
		},
	)

	sendStream := func() (http.Header, string, time.Duration) {
		payload, _ := json.Marshal(openai.ChatCompletionRequest{
			Model: "smart-fast",
			Messages: []openai.Message{
				{Role: "user", Content: openai.StringContent("fast please")},
			},
			Stream: true,
		})
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, stack.gwHTTP.URL+"/v1/chat/completions", bytes.NewReader(payload))
		req.Header.Set("Authorization", "Bearer tenant-acme-key")
		req.Header.Set("Content-Type", "application/json")

		start := time.Now()
		resp, err := stack.client.Do(req)
		if err != nil {
			t.Fatalf("streaming request failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("expected 200 OK, got %d: %s", resp.StatusCode, body)
		}
		text, _, sawDone := readFullSSEStream(t, resp.Body)
		elapsed := time.Since(start)
		if !sawDone {
			t.Fatal("expected [DONE] sentinel")
		}
		return resp.Header.Clone(), text, elapsed
	}

	// First 2 requests hit Primary, time out at 500ms TTFT deadline, abort Primary, and fail over to Backup.
	for i := 0; i < 2; i++ {
		hdr, text, elapsed := sendStream()
		if got := hdr.Get("X-OmniGate-Provider"); got != "anthropic-backup" {
			t.Fatalf("req %d: expected backup provider, got %q", i, got)
		}
		if got := hdr.Get("X-OmniGate-Failover-Count"); got != "1" {
			t.Fatalf("req %d: expected failover count 1, got %q", i, got)
		}
		if !strings.Contains(text, "anthropic:claude-3-5-haiku-20241022") {
			t.Fatalf("req %d: unexpected backup text %q", i, text)
		}
		// Must have aborted well before Primary's 2500ms stall.
		if elapsed >= 2000*time.Millisecond {
			t.Fatalf("req %d: failover took too long (%s); expected ~500ms abort", i, elapsed)
		}
	}

	// Primary circuit breaker MUST now be OPEN.
	primaryCB, ok := stack.gw.Router().Breaker("openai-primary")
	if !ok {
		t.Fatal("expected openai-primary circuit breaker")
	}
	if primaryCB.State() != router.StateOpen {
		t.Fatalf("expected openai-primary circuit state OPEN, got %s (snapshot=%+v)", primaryCB.State(), primaryCB.Snapshot())
	}

	// Verify /admin/circuits reports OPEN state for openai-primary.
	adminReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, stack.gwHTTP.URL+"/admin/circuits", nil)
	adminResp, err := stack.client.Do(adminReq)
	if err != nil {
		t.Fatalf("GET /admin/circuits failed: %v", err)
	}
	var snaps []router.CircuitSnapshot
	if err := json.NewDecoder(adminResp.Body).Decode(&snaps); err != nil {
		adminResp.Body.Close()
		t.Fatalf("decode /admin/circuits failed: %v", err)
	}
	adminResp.Body.Close()
	if len(snaps) != 2 {
		t.Fatalf("expected 2 circuit snapshots, got %d", len(snaps))
	}

	primaryRequestsAtOpen := stack.primaryMock.Stats().TotalRequests

	// Subsequent requests MUST skip OPEN Primary and route directly to Backup in <50ms without waiting!
	for i := 0; i < 3; i++ {
		hdr, text, elapsed := sendStream()
		if got := hdr.Get("X-OmniGate-Provider"); got != "anthropic-backup" {
			t.Fatalf("post-open req %d: expected anthropic-backup, got %q", i, got)
		}
		if got := hdr.Get("X-OmniGate-Failover-Count"); got != "0" {
			t.Fatalf("post-open req %d: expected failover count 0 when primary skipped OPEN, got %q", i, got)
		}
		if !strings.Contains(text, "anthropic:claude-3-5-haiku-20241022") {
			t.Fatalf("post-open req %d: unexpected text %q", i, text)
		}
		if elapsed >= 50*time.Millisecond {
			t.Fatalf("post-open req %d: expected direct routing to Backup in <50ms, took %s", i, elapsed)
		}
	}

	// Primary mock MUST have received zero additional requests while OPEN.
	if got := stack.primaryMock.Stats().TotalRequests; got != primaryRequestsAtOpen {
		t.Fatalf("expected zero new requests to OPEN primary (had %d, now %d)", primaryRequestsAtOpen, got)
	}

	// Primary mock MUST have zero leaked active streams after the TTFT aborts.
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		if stack.primaryMock.Stats().ActiveStreams == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if active := stack.primaryMock.Stats().ActiveStreams; active != 0 {
		t.Fatalf("expected 0 active streams on aborted primary mock, got %d", active)
	}
}
