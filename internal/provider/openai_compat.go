package provider

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/openai"
)

// OpenAICompatProvider implements Provider for OpenAI and OpenAI-compatible upstreams (e.g., Ollama).
type OpenAICompatProvider struct {
	name    string
	cfg     config.ProviderConfig
	client  *http.Client
	baseURL string
}

// NewOpenAICompat creates a provider adapter for OpenAI or Ollama.
func NewOpenAICompat(name string, cfg config.ProviderConfig, client *http.Client) *OpenAICompatProvider {
	return &OpenAICompatProvider{
		name:    name,
		cfg:     cfg,
		client:  client,
		baseURL: strings.TrimRight(cfg.BaseURL, "/"),
	}
}

func (p *OpenAICompatProvider) Name() string              { return p.name }
func (p *OpenAICompatProvider) Type() config.ProviderType { return p.cfg.Type }

func (p *OpenAICompatProvider) endpoint() string {
	if strings.HasSuffix(p.baseURL, "/v1") {
		return p.baseURL + "/chat/completions"
	}
	return p.baseURL + "/v1/chat/completions"
}

// ChatCompletion executes a non-streaming /v1/chat/completions request.
func (p *OpenAICompatProvider) ChatCompletion(ctx context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
	upstreamReq := req.Clone()
	upstreamReq.Stream = false
	upstreamReq.StreamOptions = nil

	bodyBytes, err := json.Marshal(upstreamReq)
	if err != nil {
		return nil, fmt.Errorf("marshal openai request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint(), bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("build openai http request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	if p.cfg.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+p.cfg.APIKey)
	}

	resp, err := p.client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("provider %s request failed: %w", p.name, err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxDrainBytes))
		return nil, parseUpstreamError(p.name, resp.StatusCode, resp.Header, errBody)
	}

	var out openai.ChatCompletionResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("provider %s decode response: %w", p.name, err)
	}
	return &out, nil
}

// ChatCompletionStream executes a streaming /v1/chat/completions request and injects
// stream_options: {"include_usage": true} so exact token usage is always captured.
func (p *OpenAICompatProvider) ChatCompletionStream(ctx context.Context, req *openai.ChatCompletionRequest) (StreamReader, error) {
	upstreamReq := req.Clone()
	upstreamReq.Stream = true
	if upstreamReq.StreamOptions == nil {
		upstreamReq.StreamOptions = &openai.StreamOptions{IncludeUsage: true}
	} else {
		upstreamReq.StreamOptions.IncludeUsage = true
	}

	bodyBytes, err := json.Marshal(upstreamReq)
	if err != nil {
		return nil, fmt.Errorf("marshal openai stream request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint(), bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("build openai stream http request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "text/event-stream")
	if p.cfg.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+p.cfg.APIKey)
	}

	startTime := time.Now()
	resp, err := p.client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("provider %s stream request failed: %w", p.name, err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxDrainBytes))
		_ = resp.Body.Close()
		return nil, parseUpstreamError(p.name, resp.StatusCode, resp.Header, errBody)
	}

	return &openAIStreamReader{
		ctx:       ctx,
		body:      resp.Body,
		reader:    bufio.NewReaderSize(resp.Body, 64*1024),
		startTime: startTime,
	}, nil
}

type openAIStreamReader struct {
	ctx       context.Context
	body      io.ReadCloser
	reader    *bufio.Reader
	startTime time.Time

	mu        sync.Mutex
	ttft      time.Duration
	ttftSet   bool
	usage     *openai.Usage
	closed    bool
	closeOnce sync.Once
}

func (s *openAIStreamReader) Recv() (*openai.ChatCompletionChunk, error) {
	for {
		if err := s.ctx.Err(); err != nil {
			_ = s.Close()
			return nil, err
		}

		line, err := s.reader.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytes.TrimSpace(line)
			if bytes.HasPrefix(trimmed, []byte("data:")) {
				payload := bytes.TrimSpace(trimmed[len("data:"):])
				if len(payload) == 0 {
					continue
				}
				if bytes.Equal(payload, []byte("[DONE]")) {
					_ = s.Close()
					return nil, io.EOF
				}

				var chunk openai.ChatCompletionChunk
				if uErr := json.Unmarshal(payload, &chunk); uErr != nil {
					_ = s.Close()
					return nil, fmt.Errorf("decode openai sse chunk: %w", uErr)
				}

				s.mu.Lock()
				if !s.ttftSet && chunk.HasContentToken() {
					s.ttft = time.Since(s.startTime)
					s.ttftSet = true
				}
				if chunk.Usage != nil {
					u := *chunk.Usage
					s.usage = &u
				}
				s.mu.Unlock()

				return &chunk, nil
			}
		}

		if err != nil {
			_ = s.Close()
			if errors.Is(err, io.EOF) {
				return nil, io.EOF
			}
			if ctxErr := s.ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, fmt.Errorf("read openai sse stream: %w", err)
		}
	}
}

func (s *openAIStreamReader) Usage() *openai.Usage {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.usage == nil {
		return nil
	}
	u := *s.usage
	return &u
}

func (s *openAIStreamReader) TTFT() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ttft
}

func (s *openAIStreamReader) Close() error {
	var closeErr error
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		if s.body != nil {
			closeErr = s.body.Close()
		}
	})
	return closeErr
}

func parseUpstreamError(providerName string, status int, headers http.Header, body []byte) *UpstreamError {
	msg := strings.TrimSpace(string(body))
	// Try OpenAI error format first.
	var openAIErr openai.ErrorResponse
	if json.Unmarshal(body, &openAIErr) == nil && openAIErr.Error.Message != "" {
		msg = openAIErr.Error.Message
	} else {
		// Try Anthropic error format: {"type":"error","error":{"type":"...","message":"..."}}
		var anthErr struct {
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
			Message string `json:"message"`
		}
		if json.Unmarshal(body, &anthErr) == nil {
			if anthErr.Error.Message != "" {
				msg = anthErr.Error.Message
			} else if anthErr.Message != "" {
				msg = anthErr.Message
			}
		}
	}
	return &UpstreamError{
		Provider:   providerName,
		StatusCode: status,
		Message:    msg,
		Body:       body,
		RetryAfter: parseRetryAfter(headers),
	}
}
