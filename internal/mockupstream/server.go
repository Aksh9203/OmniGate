package mockupstream

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Aksh9203/omnigate/internal/openai"
)

// ChaosConfig controls runtime fault and latency injection on the mock upstream server.
type ChaosConfig struct {
	Error429Rate      float64 `json:"error_429_rate"`
	Error503Rate      float64 `json:"error_503_rate"`
	TTFTMs            int     `json:"ttft_ms"`
	TokenDelayMs      int     `json:"token_delay_ms"`
	TokensPerResponse int     `json:"tokens_per_response"`
}

// DefaultChaosConfig returns a low-latency, zero-error default configuration.
func DefaultChaosConfig() ChaosConfig {
	return ChaosConfig{
		Error429Rate:      0,
		Error503Rate:      0,
		TTFTMs:            5,
		TokenDelayMs:      2,
		TokensPerResponse: 8,
	}
}

// Stats captures live concurrency and cancellation telemetry for testing and load verification.
type Stats struct {
	TotalRequests    int64 `json:"total_requests"`
	ActiveStreams    int64 `json:"active_streams"`
	CompletedStreams int64 `json:"completed_streams"`
	CanceledStreams  int64 `json:"canceled_streams"`
	Errors429        int64 `json:"errors_429"`
	Errors503        int64 `json:"errors_503"`
	IncludeUsageSeen int64 `json:"include_usage_seen"`
}

// Server simulates both OpenAI (/v1/chat/completions) and Anthropic (/v1/messages) upstreams
// with JSON + SSE streaming and runtime-configurable chaos controls.
type Server struct {
	mu    sync.RWMutex
	chaos ChaosConfig

	reqCounter       atomic.Int64
	activeStreams    atomic.Int64
	completedStreams atomic.Int64
	canceledStreams  atomic.Int64
	errors429        atomic.Int64
	errors503        atomic.Int64
	includeUsageSeen atomic.Int64
}

// NewServer constructs a mock upstream server with the given initial ChaosConfig.
func NewServer(initial ChaosConfig) *Server {
	if initial.TokensPerResponse <= 0 {
		initial.TokensPerResponse = 8
	}
	return &Server{
		chaos: initial,
	}
}

// Chaos returns a copy of the current ChaosConfig.
func (s *Server) Chaos() ChaosConfig {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.chaos
}

// SetChaos atomically updates the active ChaosConfig.
func (s *Server) SetChaos(cfg ChaosConfig) {
	if cfg.TokensPerResponse <= 0 {
		cfg.TokensPerResponse = 1
	}
	s.mu.Lock()
	s.chaos = cfg
	s.mu.Unlock()
}

// Stats returns a snapshot of server request/stream counters.
func (s *Server) Stats() Stats {
	return Stats{
		TotalRequests:    s.reqCounter.Load(),
		ActiveStreams:    s.activeStreams.Load(),
		CompletedStreams: s.completedStreams.Load(),
		CanceledStreams:  s.canceledStreams.Load(),
		Errors429:        s.errors429.Load(),
		Errors503:        s.errors503.Load(),
		IncludeUsageSeen: s.includeUsageSeen.Load(),
	}
}

// Handler returns the http.Handler mounting OpenAI, Anthropic, admin, and health endpoints.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /admin/chaos", s.handleGetChaos)
	mux.HandleFunc("POST /admin/chaos", s.handlePostChaos)
	mux.HandleFunc("GET /admin/stats", s.handleStats)
	mux.HandleFunc("POST /v1/chat/completions", s.handleOpenAIChat)
	mux.HandleFunc("POST /v1/messages", s.handleAnthropicMessages)
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleGetChaos(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.Chaos())
}

func (s *Server) handlePostChaos(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	// Partial update support: start from current config so callers can update individual fields.
	cur := s.Chaos()
	var patch struct {
		Error429Rate      *float64 `json:"error_429_rate"`
		Error503Rate      *float64 `json:"error_503_rate"`
		TTFTMs            *int     `json:"ttft_ms"`
		TokenDelayMs      *int     `json:"token_delay_ms"`
		TokensPerResponse *int     `json:"tokens_per_response"`
	}
	if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json: " + err.Error()})
		return
	}
	if patch.Error429Rate != nil {
		cur.Error429Rate = clampRate(*patch.Error429Rate)
	}
	if patch.Error503Rate != nil {
		cur.Error503Rate = clampRate(*patch.Error503Rate)
	}
	if patch.TTFTMs != nil && *patch.TTFTMs >= 0 {
		cur.TTFTMs = *patch.TTFTMs
	}
	if patch.TokenDelayMs != nil && *patch.TokenDelayMs >= 0 {
		cur.TokenDelayMs = *patch.TokenDelayMs
	}
	if patch.TokensPerResponse != nil && *patch.TokensPerResponse > 0 {
		cur.TokensPerResponse = *patch.TokensPerResponse
	}
	s.SetChaos(cur)
	writeJSON(w, http.StatusOK, cur)
}

func (s *Server) handleStats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.Stats())
}

func (s *Server) maybeInjectError(w http.ResponseWriter, cfg ChaosConfig, anthropicFormat bool) bool {
	roll := rand.Float64()
	if roll < cfg.Error429Rate {
		s.errors429.Add(1)
		w.Header().Set("Retry-After", "1")
		if anthropicFormat {
			writeJSON(w, http.StatusTooManyRequests, map[string]any{
				"type": "error",
				"error": map[string]string{
					"type":    "rate_limit_error",
					"message": "mock upstream injected 429 rate limit",
				},
			})
		} else {
			writeJSON(w, http.StatusTooManyRequests, openai.NewErrorResponse(
				"mock upstream injected 429 rate limit", "rate_limit_error", "rate_limit_exceeded",
			))
		}
		return true
	}
	if roll < cfg.Error429Rate+cfg.Error503Rate {
		s.errors503.Add(1)
		if anthropicFormat {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"type": "error",
				"error": map[string]string{
					"type":    "overloaded_error",
					"message": "mock upstream injected 503 service unavailable",
				},
			})
		} else {
			writeJSON(w, http.StatusServiceUnavailable, openai.NewErrorResponse(
				"mock upstream injected 503 service unavailable", "server_error", "service_unavailable",
			))
		}
		return true
	}
	return false
}

func (s *Server) handleOpenAIChat(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	seq := s.reqCounter.Add(1)
	cfg := s.Chaos()

	var req openai.ChatCompletionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, openai.NewErrorResponse("invalid request body: "+err.Error(), "invalid_request_error", "invalid_json"))
		return
	}
	if req.Model == "" {
		req.Model = "mock-gpt-4o-mini"
	}

	if s.maybeInjectError(w, cfg, false) {
		return
	}

	promptTokens := estimatePromptTokens(req.Messages)
	tokens := generateMockTokens("openai", req.Model, cfg.TokensPerResponse)
	completionTokens := len(tokens)
	id := fmt.Sprintf("chatcmpl-mock-%d", seq)
	created := time.Now().Unix()

	if !req.Stream {
		if !sleepWithContext(r.Context(), time.Duration(cfg.TTFTMs)*time.Millisecond) {
			return
		}
		resp := openai.ChatCompletionResponse{
			ID:      id,
			Object:  "chat.completion",
			Created: created,
			Model:   req.Model,
			Choices: []openai.Choice{
				{
					Index: 0,
					Message: openai.Message{
						Role:    "assistant",
						Content: openai.StringContent(strings.Join(tokens, "")),
					},
					FinishReason: openai.StringPtr("stop"),
				},
			},
			Usage: &openai.Usage{
				PromptTokens:     promptTokens,
				CompletionTokens: completionTokens,
				TotalTokens:      promptTokens + completionTokens,
			},
		}
		writeJSON(w, http.StatusOK, resp)
		return
	}

	includeUsage := req.StreamOptions != nil && req.StreamOptions.IncludeUsage
	if includeUsage {
		s.includeUsageSeen.Add(1)
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, openai.NewErrorResponse("streaming unsupported", "server_error", "no_flusher"))
		return
	}

	s.activeStreams.Add(1)
	defer s.activeStreams.Add(-1)

	if !sleepWithContext(r.Context(), time.Duration(cfg.TTFTMs)*time.Millisecond) {
		s.canceledStreams.Add(1)
		return
	}

	setSSEHeaders(w)
	flusher.Flush()

	// Initial role chunk.
	empty := ""
	if err := writeOpenAISSEChunk(w, flusher, &openai.ChatCompletionChunk{
		ID:      id,
		Object:  "chat.completion.chunk",
		Created: created,
		Model:   req.Model,
		Choices: []openai.ChunkChoice{
			{
				Index: 0,
				Delta: openai.Delta{Role: "assistant", Content: &empty},
			},
		},
	}); err != nil {
		s.canceledStreams.Add(1)
		return
	}

	for i, tok := range tokens {
		if i > 0 && cfg.TokenDelayMs > 0 {
			if !sleepWithContext(r.Context(), time.Duration(cfg.TokenDelayMs)*time.Millisecond) {
				s.canceledStreams.Add(1)
				return
			}
		}
		if r.Context().Err() != nil {
			s.canceledStreams.Add(1)
			return
		}
		t := tok
		if err := writeOpenAISSEChunk(w, flusher, &openai.ChatCompletionChunk{
			ID:      id,
			Object:  "chat.completion.chunk",
			Created: created,
			Model:   req.Model,
			Choices: []openai.ChunkChoice{
				{
					Index: 0,
					Delta: openai.Delta{Content: &t},
				},
			},
		}); err != nil {
			s.canceledStreams.Add(1)
			return
		}
	}

	// Finish chunk.
	if err := writeOpenAISSEChunk(w, flusher, &openai.ChatCompletionChunk{
		ID:      id,
		Object:  "chat.completion.chunk",
		Created: created,
		Model:   req.Model,
		Choices: []openai.ChunkChoice{
			{
				Index:        0,
				Delta:        openai.Delta{},
				FinishReason: openai.StringPtr("stop"),
			},
		},
	}); err != nil {
		s.canceledStreams.Add(1)
		return
	}

	// Optional final usage chunk when stream_options.include_usage is true.
	if includeUsage {
		if err := writeOpenAISSEChunk(w, flusher, &openai.ChatCompletionChunk{
			ID:      id,
			Object:  "chat.completion.chunk",
			Created: created,
			Model:   req.Model,
			Choices: []openai.ChunkChoice{},
			Usage: &openai.Usage{
				PromptTokens:     promptTokens,
				CompletionTokens: completionTokens,
				TotalTokens:      promptTokens + completionTokens,
			},
		}); err != nil {
			s.canceledStreams.Add(1)
			return
		}
	}

	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	flusher.Flush()
	s.completedStreams.Add(1)
}

type mockAnthropicRequest struct {
	Model     string `json:"model"`
	System    string `json:"system"`
	MaxTokens int    `json:"max_tokens"`
	Stream    bool   `json:"stream"`
	Messages  []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"messages"`
}

func (s *Server) handleAnthropicMessages(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	seq := s.reqCounter.Add(1)
	cfg := s.Chaos()

	var req mockAnthropicRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"type":  "error",
			"error": map[string]string{"type": "invalid_request_error", "message": "invalid json: " + err.Error()},
		})
		return
	}
	if req.Model == "" {
		req.Model = "claude-3-5-haiku-20241022"
	}

	if s.maybeInjectError(w, cfg, true) {
		return
	}

	inputTokens := countWords(req.System)
	for _, m := range req.Messages {
		inputTokens += countWords(m.Content) + 4
	}
	if inputTokens < 5 {
		inputTokens = 12
	}

	tokens := generateMockTokens("anthropic", req.Model, cfg.TokensPerResponse)
	outputTokens := len(tokens)
	msgID := fmt.Sprintf("msg_mock_%d", seq)

	if !req.Stream {
		if !sleepWithContext(r.Context(), time.Duration(cfg.TTFTMs)*time.Millisecond) {
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"id":    msgID,
			"type":  "message",
			"role":  "assistant",
			"model": req.Model,
			"content": []map[string]string{
				{"type": "text", "text": strings.Join(tokens, "")},
			},
			"stop_reason":   "end_turn",
			"stop_sequence": nil,
			"usage": map[string]int{
				"input_tokens":  inputTokens,
				"output_tokens": outputTokens,
			},
		})
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"type":  "error",
			"error": map[string]string{"type": "api_error", "message": "streaming unsupported"},
		})
		return
	}

	s.activeStreams.Add(1)
	defer s.activeStreams.Add(-1)

	if !sleepWithContext(r.Context(), time.Duration(cfg.TTFTMs)*time.Millisecond) {
		s.canceledStreams.Add(1)
		return
	}

	setSSEHeaders(w)
	flusher.Flush()

	if err := writeAnthropicSSE(w, flusher, "message_start", map[string]any{
		"type": "message_start",
		"message": map[string]any{
			"id":            msgID,
			"type":          "message",
			"role":          "assistant",
			"model":         req.Model,
			"content":       []any{},
			"stop_reason":   nil,
			"stop_sequence": nil,
			"usage": map[string]int{
				"input_tokens":  inputTokens,
				"output_tokens": 1,
			},
		},
	}); err != nil {
		s.canceledStreams.Add(1)
		return
	}

	if err := writeAnthropicSSE(w, flusher, "content_block_start", map[string]any{
		"type":  "content_block_start",
		"index": 0,
		"content_block": map[string]string{
			"type": "text",
			"text": "",
		},
	}); err != nil {
		s.canceledStreams.Add(1)
		return
	}

	for i, tok := range tokens {
		if i > 0 && cfg.TokenDelayMs > 0 {
			if !sleepWithContext(r.Context(), time.Duration(cfg.TokenDelayMs)*time.Millisecond) {
				s.canceledStreams.Add(1)
				return
			}
		}
		if r.Context().Err() != nil {
			s.canceledStreams.Add(1)
			return
		}
		if err := writeAnthropicSSE(w, flusher, "content_block_delta", map[string]any{
			"type":  "content_block_delta",
			"index": 0,
			"delta": map[string]string{
				"type": "text_delta",
				"text": tok,
			},
		}); err != nil {
			s.canceledStreams.Add(1)
			return
		}
	}

	if err := writeAnthropicSSE(w, flusher, "content_block_stop", map[string]any{
		"type":  "content_block_stop",
		"index": 0,
	}); err != nil {
		s.canceledStreams.Add(1)
		return
	}

	if err := writeAnthropicSSE(w, flusher, "message_delta", map[string]any{
		"type": "message_delta",
		"delta": map[string]any{
			"stop_reason":   "end_turn",
			"stop_sequence": nil,
		},
		"usage": map[string]int{
			"output_tokens": outputTokens,
		},
	}); err != nil {
		s.canceledStreams.Add(1)
		return
	}

	if err := writeAnthropicSSE(w, flusher, "message_stop", map[string]any{
		"type": "message_stop",
	}); err != nil {
		s.canceledStreams.Add(1)
		return
	}

	s.completedStreams.Add(1)
}

func setSSEHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
}

func writeOpenAISSEChunk(w http.ResponseWriter, flusher http.Flusher, chunk *openai.ChatCompletionChunk) error {
	b, err := json.Marshal(chunk)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "data: %s\n\n", b); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

func writeAnthropicSSE(w http.ResponseWriter, flusher http.Flusher, event string, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func clampRate(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func estimatePromptTokens(msgs []openai.Message) int {
	total := 0
	for _, m := range msgs {
		total += countWords(m.Content.Text()) + 4
	}
	if total < 5 {
		return 10
	}
	return total
}

func countWords(s string) int {
	return len(strings.Fields(s))
}

func generateMockTokens(flavor, model string, n int) []string {
	if n <= 0 {
		n = 1
	}
	vocab := []string{"Hello", " from", " OmniGate", " mock", " (" + flavor + ":", model + ")", " streaming", " response", " token", "."}
	out := make([]string, n)
	for i := 0; i < n; i++ {
		if i < len(vocab) {
			out[i] = vocab[i]
		} else {
			out[i] = fmt.Sprintf(" tok%d", i)
		}
	}
	return out
}
