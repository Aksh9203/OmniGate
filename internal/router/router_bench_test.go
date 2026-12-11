package router

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/openai"
	"github.com/Aksh9203/omnigate/internal/provider"
)

// BenchmarkCircuitBreakerAllowRecord measures concurrent sliding-window circuit breaker hot-path throughput.
func BenchmarkCircuitBreakerAllowRecord(b *testing.B) {
	cb := NewCircuitBreaker("openai-primary", config.CircuitBreakerConfig{
		Window:         30 * time.Second,
		BucketDuration: 1 * time.Second,
		MinSamples:     10,
		MaxErrorRate:   0.30,
		TTFTSLO:        1500 * time.Millisecond,
		MaxSlowRate:    0.50,
		OpenCooldown:   15 * time.Second,
		ProbeRequests:  3,
	}, RealClock{})

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			allowed, probe := cb.Allow()
			if allowed {
				cb.RecordSuccess(25*time.Millisecond, probe)
			}
		}
	})
}

// BenchmarkRouterNonStreamingDispatch measures Router.ChatCompletion hot-path overhead excluding network I/O.
func BenchmarkRouterNonStreamingDispatch(b *testing.B) {
	respFixture := &openai.ChatCompletionResponse{
		ID:      "chatcmpl-bench",
		Object:  "chat.completion",
		Created: 1700000000,
		Model:   "gpt-4o-mini",
		Choices: []openai.Choice{
			{
				Index:        0,
				Message:      openai.Message{Role: "assistant", Content: openai.StringContent("ok")},
				FinishReason: openai.StringPtr("stop"),
			},
		},
		Usage: &openai.Usage{PromptTokens: 10, CompletionTokens: 2, TotalTokens: 12},
	}

	p1 := &stubProvider{
		name:  "openai-primary",
		pType: config.ProviderTypeOpenAI,
		compFn: func(_ context.Context, _ *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
			return respFixture, nil
		},
	}

	cfg := &config.Config{
		CircuitBreaker: testCBConfig(),
		Providers: map[string]config.ProviderConfig{
			"openai-primary": {Type: config.ProviderTypeOpenAI, Timeout: 5 * time.Second},
		},
		Models: map[string]config.ModelRoute{
			"smart-fast": {
				Targets: []config.RouteTarget{
					{Provider: "openai-primary", Model: "gpt-4o-mini", Priority: 1, TTFTTimeout: time.Second},
				},
			},
		},
	}

	rtr, err := New(cfg, map[string]provider.Provider{"openai-primary": p1}, RealClock{})
	if err != nil {
		b.Fatalf("router.New failed: %v", err)
	}

	req := &openai.ChatCompletionRequest{
		Model:    "smart-fast",
		Messages: []openai.Message{{Role: "user", Content: openai.StringContent("ping")}},
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := rtr.ChatCompletion(ctx, req); err != nil {
			b.Fatalf("ChatCompletion failed: %v", err)
		}
	}
}

// BenchmarkRouterStreamingPreFirstByte measures pre-first-byte buffering and chunk drain throughput (chunks/sec).
func BenchmarkRouterStreamingPreFirstByte(b *testing.B) {
	const tokensPerStream = 20
	empty := ""
	tok := " token"
	stop := "stop"

	chunks := make([]*openai.ChatCompletionChunk, 0, tokensPerStream+3)
	chunks = append(chunks, &openai.ChatCompletionChunk{
		ID:      "chatcmpl-stream-bench",
		Object:  "chat.completion.chunk",
		Model:   "gpt-4o-mini",
		Choices: []openai.ChunkChoice{{Index: 0, Delta: openai.Delta{Role: "assistant", Content: &empty}}},
	})
	for i := 0; i < tokensPerStream; i++ {
		chunks = append(chunks, &openai.ChatCompletionChunk{
			ID:      "chatcmpl-stream-bench",
			Object:  "chat.completion.chunk",
			Model:   "gpt-4o-mini",
			Choices: []openai.ChunkChoice{{Index: 0, Delta: openai.Delta{Content: &tok}}},
		})
	}
	chunks = append(chunks, &openai.ChatCompletionChunk{
		ID:      "chatcmpl-stream-bench",
		Object:  "chat.completion.chunk",
		Model:   "gpt-4o-mini",
		Choices: []openai.ChunkChoice{{Index: 0, Delta: openai.Delta{}, FinishReason: &stop}},
	})

	p1 := &stubProvider{
		name:  "openai-primary",
		pType: config.ProviderTypeOpenAI,
		streamFn: func(_ context.Context, _ *openai.ChatCompletionRequest) (provider.StreamReader, error) {
			return &sliceStreamReader{chunks: chunks}, nil
		},
	}

	cfg := &config.Config{
		CircuitBreaker: testCBConfig(),
		Providers: map[string]config.ProviderConfig{
			"openai-primary": {Type: config.ProviderTypeOpenAI, Timeout: 5 * time.Second},
		},
		Models: map[string]config.ModelRoute{
			"smart-fast": {
				Targets: []config.RouteTarget{
					{Provider: "openai-primary", Model: "gpt-4o-mini", Priority: 1, TTFTTimeout: time.Second},
				},
			},
		},
	}

	rtr, err := New(cfg, map[string]provider.Provider{"openai-primary": p1}, RealClock{})
	if err != nil {
		b.Fatalf("router.New failed: %v", err)
	}

	req := &openai.ChatCompletionRequest{
		Model:    "smart-fast",
		Messages: []openai.Message{{Role: "user", Content: openai.StringContent("stream ping")}},
		Stream:   true,
	}
	ctx := context.Background()

	var totalChunks int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := rtr.ChatCompletionStream(ctx, req)
		if err != nil {
			b.Fatalf("ChatCompletionStream failed: %v", err)
		}
		for {
			_, recvErr := res.Stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			if recvErr != nil {
				b.Fatalf("Recv failed: %v", recvErr)
			}
			totalChunks++
		}
		_ = res.Stream.Close()
	}

	elapsed := b.Elapsed()
	if elapsed > 0 {
		b.ReportMetric(float64(totalChunks)/elapsed.Seconds(), "chunks/sec")
	}
}
