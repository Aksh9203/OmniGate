package provider

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/openai"
)

// StreamReader reads normalized OpenAI SSE chunks from an upstream provider stream.
// Callers MUST invoke Close() when finished to guarantee zero connection/goroutine leaks.
type StreamReader interface {
	// Recv returns the next normalized OpenAI chunk, or io.EOF when the stream completes cleanly.
	Recv() (*openai.ChatCompletionChunk, error)
	// Usage returns the final token usage observed on the stream, or nil if unavailable.
	Usage() *openai.Usage
	// TTFT returns the measured Time-To-First-Token from request start to first content token.
	TTFT() time.Duration
	// Close closes the underlying upstream response body and releases resources.
	Close() error
}

// Provider defines the unified interface for all upstream LLM providers.
type Provider interface {
	Name() string
	Type() config.ProviderType
	ChatCompletion(ctx context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error)
	ChatCompletionStream(ctx context.Context, req *openai.ChatCompletionRequest) (StreamReader, error)
}

// UpstreamError captures structured HTTP errors returned by an upstream provider.
type UpstreamError struct {
	Provider   string
	StatusCode int
	Message    string
	Body       []byte
	RetryAfter time.Duration
}

// Error implements error.
func (e *UpstreamError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("provider %s upstream status %d: %s", e.Provider, e.StatusCode, e.Message)
	}
	return fmt.Sprintf("provider %s upstream status %d", e.Provider, e.StatusCode)
}

// Retryable reports whether this upstream error is eligible for failover (429 or 5xx).
func (e *UpstreamError) Retryable() bool {
	return e.StatusCode == http.StatusTooManyRequests || e.StatusCode >= http.StatusInternalServerError
}

func parseRetryAfter(h http.Header) time.Duration {
	v := strings.TrimSpace(h.Get("Retry-After"))
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(v); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

// NewFromConfig constructs the appropriate Provider implementation backed by the shared tuned HTTP client.
func NewFromConfig(name string, cfg config.ProviderConfig, client *http.Client) (Provider, error) {
	if client == nil {
		return nil, fmt.Errorf("provider %q: nil http client (never use http.DefaultClient)", name)
	}
	switch cfg.Type {
	case config.ProviderTypeOpenAI, config.ProviderTypeOllama:
		return NewOpenAICompat(name, cfg, client), nil
	case config.ProviderTypeAnthropic:
		return NewAnthropic(name, cfg, client), nil
	case config.ProviderTypeBedrock:
		return NewBedrock(name, cfg, client), nil
	default:
		return nil, fmt.Errorf("provider %q: unsupported type %q", name, cfg.Type)
	}
}
