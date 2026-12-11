package router

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/openai"
	"github.com/Aksh9203/omnigate/internal/provider"
)

type stubProvider struct {
	name       string
	pType      config.ProviderType
	calls      atomic.Int64
	compFn     func(ctx context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error)
	streamFn   func(ctx context.Context, req *openai.ChatCompletionRequest) (provider.StreamReader, error)
}

func (s *stubProvider) Name() string              { return s.name }
func (s *stubProvider) Type() config.ProviderType { return s.pType }
func (s *stubProvider) ChatCompletion(ctx context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
	s.calls.Add(1)
	return s.compFn(ctx, req)
}
func (s *stubProvider) ChatCompletionStream(ctx context.Context, req *openai.ChatCompletionRequest) (provider.StreamReader, error) {
	s.calls.Add(1)
	return s.streamFn(ctx, req)
}

type sliceStreamReader struct {
	chunks []*openai.ChatCompletionChunk
	idx    int
	closed atomic.Bool
}

func (s *sliceStreamReader) Recv() (*openai.ChatCompletionChunk, error) {
	if s.idx >= len(s.chunks) {
		return nil, io.EOF
	}
	ch := s.chunks[s.idx]
	s.idx++
	return ch, nil
}
func (s *sliceStreamReader) Usage() *openai.Usage { return nil }
func (s *sliceStreamReader) TTFT() time.Duration  { return time.Millisecond }
func (s *sliceStreamReader) Close() error {
	s.closed.Store(true)
	return nil
}

func TestRouterAllOpenProbesLeastRecentlyFailed(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))

	p1 := &stubProvider{
		name:  "p1",
		pType: config.ProviderTypeOpenAI,
		compFn: func(_ context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
			return &openai.ChatCompletionResponse{ID: "from-p1", Model: req.Model}, nil
		},
	}
	p2 := &stubProvider{
		name:  "p2",
		pType: config.ProviderTypeAnthropic,
		compFn: func(_ context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
			return &openai.ChatCompletionResponse{ID: "from-p2", Model: req.Model}, nil
		},
	}

	cfg := &config.Config{
		CircuitBreaker: config.CircuitBreakerConfig{
			Window:         30 * time.Second,
			BucketDuration: 1 * time.Second,
			MinSamples:     2,
			MaxErrorRate:   0.30,
			TTFTSLO:        500 * time.Millisecond,
			MaxSlowRate:    0.50,
			OpenCooldown:   60 * time.Second,
			ProbeRequests:  2,
		},
		Providers: map[string]config.ProviderConfig{
			"p1": {Type: config.ProviderTypeOpenAI, Timeout: 5 * time.Second},
			"p2": {Type: config.ProviderTypeAnthropic, Timeout: 5 * time.Second},
		},
		Models: map[string]config.ModelRoute{
			"smart-fast": {
				Targets: []config.RouteTarget{
					{Provider: "p1", Model: "m1", Priority: 1, TTFTTimeout: time.Second},
					{Provider: "p2", Model: "m2", Priority: 2, TTFTTimeout: time.Second},
				},
			},
		},
	}

	rtr, err := New(cfg, map[string]provider.Provider{"p1": p1, "p2": p2}, clk)
	if err != nil {
		t.Fatalf("router.New failed: %v", err)
	}

	// Open p2 earlier (t=0), open p1 later (t=10s) -> p2 is least-recently-failed.
	cb2, _ := rtr.Breaker("p2")
	cb2.RecordFailure(10*time.Millisecond, false)
	cb2.RecordFailure(10*time.Millisecond, false)

	clk.Advance(10 * time.Second)
	cb1, _ := rtr.Breaker("p1")
	cb1.RecordFailure(10*time.Millisecond, false)
	cb1.RecordFailure(10*time.Millisecond, false)

	if cb1.State() != StateOpen || cb2.State() != StateOpen {
		t.Fatalf("expected both circuits OPEN, got p1=%s p2=%s", cb1.State(), cb2.State())
	}

	res, err := rtr.ChatCompletion(context.Background(), &openai.ChatCompletionRequest{
		Model:    "smart-fast",
		Messages: []openai.Message{{Role: "user", Content: openai.StringContent("hi")}},
	})
	if err != nil {
		t.Fatalf("all-open probe failed: %v", err)
	}
	if res.Provider != "p2" {
		t.Fatalf("expected least-recently-failed provider p2 to be probed, got %q", res.Provider)
	}
	if p1.calls.Load() != 0 || p2.calls.Load() != 1 {
		t.Fatalf("unexpected call counts p1=%d p2=%d", p1.calls.Load(), p2.calls.Load())
	}
}

func TestRouterDoesNotFailoverOn400ClientError(t *testing.T) {
	p1 := &stubProvider{
		name:  "p1",
		pType: config.ProviderTypeOpenAI,
		compFn: func(_ context.Context, _ *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
			return nil, &provider.UpstreamError{
				Provider:   "p1",
				StatusCode: http.StatusBadRequest,
				Message:    "invalid prompt",
			}
		},
	}
	p2 := &stubProvider{
		name:  "p2",
		pType: config.ProviderTypeAnthropic,
		compFn: func(_ context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
			return &openai.ChatCompletionResponse{ID: "should-not-call"}, nil
		},
	}

	cfg := &config.Config{
		CircuitBreaker: testCBConfig(),
		Providers: map[string]config.ProviderConfig{
			"p1": {Type: config.ProviderTypeOpenAI, Timeout: 5 * time.Second},
			"p2": {Type: config.ProviderTypeAnthropic, Timeout: 5 * time.Second},
		},
		Models: map[string]config.ModelRoute{
			"smart-fast": {
				Targets: []config.RouteTarget{
					{Provider: "p1", Model: "m1", Priority: 1, TTFTTimeout: time.Second},
					{Provider: "p2", Model: "m2", Priority: 2, TTFTTimeout: time.Second},
				},
			},
		},
	}
	rtr, _ := New(cfg, map[string]provider.Provider{"p1": p1, "p2": p2}, nil)

	_, err := rtr.ChatCompletion(context.Background(), &openai.ChatCompletionRequest{
		Model:    "smart-fast",
		Messages: []openai.Message{{Role: "user", Content: openai.StringContent("bad")}},
	})
	var upErr *provider.UpstreamError
	if !errors.As(err, &upErr) || upErr.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 UpstreamError, got %v", err)
	}
	if p2.calls.Load() != 0 {
		t.Fatalf("expected backup provider NOT called on 400 client error, got %d calls", p2.calls.Load())
	}
	cb1, _ := rtr.Breaker("p1")
	if cb1.Snapshot().ErrorCount != 0 {
		t.Fatalf("expected 400 client error NOT to poison circuit breaker, got errors=%d", cb1.Snapshot().ErrorCount)
	}
}

func TestRouterStreamFailsOverOnPrematureEOFBeforeFirstToken(t *testing.T) {
	empty := ""
	hi := "Hello!"
	p1 := &stubProvider{
		name:  "p1",
		pType: config.ProviderTypeOpenAI,
		streamFn: func(_ context.Context, _ *openai.ChatCompletionRequest) (provider.StreamReader, error) {
			// Emits role chunk only, then closes prematurely without any content token.
			return &sliceStreamReader{
				chunks: []*openai.ChatCompletionChunk{
					{ID: "p1", Choices: []openai.ChunkChoice{{Delta: openai.Delta{Role: "assistant", Content: &empty}}}},
				},
			}, nil
		},
	}
	p2 := &stubProvider{
		name:  "p2",
		pType: config.ProviderTypeAnthropic,
		streamFn: func(_ context.Context, _ *openai.ChatCompletionRequest) (provider.StreamReader, error) {
			return &sliceStreamReader{
				chunks: []*openai.ChatCompletionChunk{
					{ID: "p2", Choices: []openai.ChunkChoice{{Delta: openai.Delta{Role: "assistant", Content: &empty}}}},
					{ID: "p2", Choices: []openai.ChunkChoice{{Delta: openai.Delta{Content: &hi}}}},
				},
			}, nil
		},
	}

	cfg := &config.Config{
		CircuitBreaker: testCBConfig(),
		Providers: map[string]config.ProviderConfig{
			"p1": {Type: config.ProviderTypeOpenAI, Timeout: 5 * time.Second},
			"p2": {Type: config.ProviderTypeAnthropic, Timeout: 5 * time.Second},
		},
		Models: map[string]config.ModelRoute{
			"smart-fast": {
				Targets: []config.RouteTarget{
					{Provider: "p1", Model: "m1", Priority: 1, TTFTTimeout: time.Second},
					{Provider: "p2", Model: "m2", Priority: 2, TTFTTimeout: time.Second},
				},
			},
		},
	}
	rtr, _ := New(cfg, map[string]provider.Provider{"p1": p1, "p2": p2}, nil)

	res, err := rtr.ChatCompletionStream(context.Background(), &openai.ChatCompletionRequest{
		Model:    "smart-fast",
		Messages: []openai.Message{{Role: "user", Content: openai.StringContent("stream")}},
		Stream:   true,
	})
	if err != nil {
		t.Fatalf("expected failover to p2, got err: %v", err)
	}
	defer res.Stream.Close()

	if res.Provider != "p2" || res.FailoverCount != 1 {
		t.Fatalf("expected provider=p2 failoverCount=1, got provider=%q failoverCount=%d", res.Provider, res.FailoverCount)
	}

	// Verify both buffered chunks (role + content) are delivered intact.
	var gotText string
	var chunkCount int
	for {
		ch, err := res.Stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv failed: %v", err)
		}
		chunkCount++
		for _, c := range ch.Choices {
			if c.Delta.Content != nil {
				gotText += *c.Delta.Content
			}
		}
	}
	if chunkCount != 2 || gotText != "Hello!" {
		t.Fatalf("expected 2 chunks with text 'Hello!', got chunks=%d text=%q", chunkCount, gotText)
	}
}
