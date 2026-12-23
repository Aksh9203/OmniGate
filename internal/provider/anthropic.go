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

const defaultAnthropicMaxTokens = 4096

// AnthropicProvider translates canonical OpenAI requests/responses/SSE streams to and from
// the Anthropic Messages API (/v1/messages).
type AnthropicProvider struct {
	name    string
	cfg     config.ProviderConfig
	client  *http.Client
	baseURL string
	version string
}

// NewAnthropic creates an Anthropic Messages API provider adapter.
func NewAnthropic(name string, cfg config.ProviderConfig, client *http.Client) *AnthropicProvider {
	version := cfg.AnthropicVersion
	if version == "" {
		version = "2023-06-01"
	}
	return &AnthropicProvider{
		name:    name,
		cfg:     cfg,
		client:  client,
		baseURL: strings.TrimRight(cfg.BaseURL, "/"),
		version: version,
	}
}

func (p *AnthropicProvider) Name() string              { return p.name }
func (p *AnthropicProvider) Type() config.ProviderType { return config.ProviderTypeAnthropic }

func (p *AnthropicProvider) endpoint() string {
	if strings.HasSuffix(p.baseURL, "/v1") {
		return p.baseURL + "/messages"
	}
	return p.baseURL + "/v1/messages"
}

// AnthropicRequest is the wire payload for POST /v1/messages.
type AnthropicRequest struct {
	Model         string             `json:"model"`
	System        string             `json:"system,omitempty"`
	Messages      []AnthropicMessage `json:"messages"`
	MaxTokens     int                `json:"max_tokens"`
	Temperature   *float64           `json:"temperature,omitempty"`
	TopP          *float64           `json:"top_p,omitempty"`
	StopSequences []string           `json:"stop_sequences,omitempty"`
	Stream        bool               `json:"stream,omitempty"`
}

// AnthropicMessage is a message item in an Anthropic request.
type AnthropicMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// AnthropicResponse is the non-streaming JSON response from POST /v1/messages.
type AnthropicResponse struct {
	ID           string                  `json:"id"`
	Type         string                  `json:"type"`
	Role         string                  `json:"role"`
	Model        string                  `json:"model"`
	Content      []AnthropicContentBlock `json:"content"`
	StopReason   string                  `json:"stop_reason"`
	StopSequence *string                 `json:"stop_sequence,omitempty"`
	Usage        AnthropicUsage          `json:"usage"`
}

// AnthropicContentBlock is a single content block in an Anthropic response.
type AnthropicContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}

// AnthropicUsage tracks input and output tokens reported by Anthropic.
type AnthropicUsage struct {
	InputTokens  int `json:"input_tokens"`
	OutputTokens int `json:"output_tokens"`
}

// TranslateOpenAIToAnthropicRequest converts an OpenAI ChatCompletionRequest into an AnthropicRequest.
func TranslateOpenAIToAnthropicRequest(req *openai.ChatCompletionRequest, stream bool) (*AnthropicRequest, error) {
	if req == nil {
		return nil, errors.New("nil request")
	}

	var systemParts []string
	messages := make([]AnthropicMessage, 0, len(req.Messages))
	for _, m := range req.Messages {
		text := m.Content.Text()
		switch m.Role {
		case "system", "developer":
			if text != "" {
				systemParts = append(systemParts, text)
			}
		case "user", "assistant":
			messages = append(messages, AnthropicMessage{
				Role:    m.Role,
				Content: text,
			})
		default:
			// Map any tool/other role safely as user context so upstream doesn't reject unknown roles.
			messages = append(messages, AnthropicMessage{
				Role:    "user",
				Content: text,
			})
		}
	}

	maxTokens := defaultAnthropicMaxTokens
	if v, ok := req.EffectiveMaxTokens(); ok {
		maxTokens = v
	}

	out := &AnthropicRequest{
		Model:         req.Model,
		System:        strings.Join(systemParts, "\n\n"),
		Messages:      messages,
		MaxTokens:     maxTokens,
		Temperature:   req.Temperature,
		TopP:          req.TopP,
		StopSequences: []string(req.Stop),
		Stream:        stream,
	}
	return out, nil
}

// TranslateAnthropicToOpenAIResponse converts a non-streaming AnthropicResponse into a canonical OpenAI response.
func TranslateAnthropicToOpenAIResponse(resp *AnthropicResponse) *openai.ChatCompletionResponse {
	var textParts []string
	for _, blk := range resp.Content {
		if blk.Type == "text" && blk.Text != "" {
			textParts = append(textParts, blk.Text)
		}
	}
	finishReason := mapAnthropicStopReason(resp.StopReason)
	id := resp.ID
	if id == "" {
		id = fmt.Sprintf("chatcmpl-anth-%d", time.Now().UnixNano())
	}

	return &openai.ChatCompletionResponse{
		ID:      id,
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   resp.Model,
		Choices: []openai.Choice{
			{
				Index: 0,
				Message: openai.Message{
					Role:    "assistant",
					Content: openai.StringContent(strings.Join(textParts, "")),
				},
				FinishReason: openai.StringPtr(finishReason),
			},
		},
		Usage: &openai.Usage{
			PromptTokens:     resp.Usage.InputTokens,
			CompletionTokens: resp.Usage.OutputTokens,
			TotalTokens:      resp.Usage.InputTokens + resp.Usage.OutputTokens,
		},
	}
}

func mapAnthropicStopReason(reason string) string {
	switch reason {
	case "end_turn", "stop_sequence":
		return "stop"
	case "max_tokens":
		return "length"
	case "tool_use":
		return "tool_calls"
	case "":
		return "stop"
	default:
		return reason
	}
}

// ChatCompletion executes a non-streaming Anthropic /v1/messages call and translates the response to OpenAI format.
func (p *AnthropicProvider) ChatCompletion(ctx context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
	anthReq, err := TranslateOpenAIToAnthropicRequest(req, false)
	if err != nil {
		return nil, err
	}

	bodyBytes, err := json.Marshal(anthReq)
	if err != nil {
		return nil, fmt.Errorf("marshal anthropic request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint(), bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("build anthropic http request: %w", err)
	}
	p.applyHeaders(httpReq, "application/json")

	resp, err := p.client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("provider %s request failed: %w", p.name, err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxDrainBytes))
		return nil, parseUpstreamError(p.name, resp.StatusCode, resp.Header, errBody)
	}

	var anthResp AnthropicResponse
	if err := json.NewDecoder(resp.Body).Decode(&anthResp); err != nil {
		return nil, fmt.Errorf("provider %s decode response: %w", p.name, err)
	}

	return TranslateAnthropicToOpenAIResponse(&anthResp), nil
}

// ChatCompletionStream executes a streaming Anthropic /v1/messages request and translates
// its SSE state machine cleanly into canonical OpenAI chunks + final usage chunk.
func (p *AnthropicProvider) ChatCompletionStream(ctx context.Context, req *openai.ChatCompletionRequest) (StreamReader, error) {
	anthReq, err := TranslateOpenAIToAnthropicRequest(req, true)
	if err != nil {
		return nil, err
	}

	bodyBytes, err := json.Marshal(anthReq)
	if err != nil {
		return nil, fmt.Errorf("marshal anthropic stream request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint(), bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("build anthropic stream http request: %w", err)
	}
	p.applyHeaders(httpReq, "text/event-stream")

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

	return NewAnthropicStreamTranslator(ctx, resp.Body, req.Model, startTime), nil
}

func (p *AnthropicProvider) applyHeaders(req *http.Request, accept string) {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", accept)
	req.Header.Set("anthropic-version", p.version)
	if p.cfg.APIKey != "" {
		req.Header.Set("x-api-key", p.cfg.APIKey)
	}
}

// anthropicSSEState represents the state machine stage for Anthropic streaming events.
type anthropicSSEState int

const (
	stateInit anthropicSSEState = iota
	stateMessageStarted
	stateStreamingContent
	stateMessageDeltaSeen
	stateMessageStopped
)

// AnthropicStreamTranslator translates an Anthropic Messages SSE byte stream into
// canonical OpenAI ChatCompletionChunks, combining input_tokens from message_start
// with output_tokens from message_delta into OpenAI's final usage chunk.
type AnthropicStreamTranslator struct {
	ctx       context.Context
	body      io.ReadCloser
	reader    *bufio.Reader
	startTime time.Time

	state        anthropicSSEState
	messageID    string
	model        string
	created      int64
	inputTokens  int
	outputTokens int
	finishSent   bool
	usageSent    bool
	pending      []*openai.ChatCompletionChunk

	mu        sync.Mutex
	ttft      time.Duration
	ttftSet   bool
	usage     *openai.Usage
	closeOnce sync.Once
}

// NewAnthropicStreamTranslator creates a StreamReader that translates an Anthropic SSE stream.
func NewAnthropicStreamTranslator(ctx context.Context, body io.ReadCloser, fallbackModel string, startTime time.Time) *AnthropicStreamTranslator {
	if startTime.IsZero() {
		startTime = time.Now()
	}
	return &AnthropicStreamTranslator{
		ctx:       ctx,
		body:      body,
		reader:    bufio.NewReaderSize(body, 64*1024),
		startTime: startTime,
		model:     fallbackModel,
		created:   time.Now().Unix(),
		state:     stateInit,
	}
}

type anthropicMessageStartEvent struct {
	Type    string `json:"type"`
	Message struct {
		ID    string         `json:"id"`
		Model string         `json:"model"`
		Usage AnthropicUsage `json:"usage"`
	} `json:"message"`
}

type anthropicContentBlockDeltaEvent struct {
	Type  string `json:"type"`
	Index int    `json:"index"`
	Delta struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"delta"`
}

type anthropicMessageDeltaEvent struct {
	Type  string `json:"type"`
	Delta struct {
		StopReason   string  `json:"stop_reason"`
		StopSequence *string `json:"stop_sequence,omitempty"`
	} `json:"delta"`
	Usage struct {
		OutputTokens int `json:"output_tokens"`
	} `json:"usage"`
}

type anthropicErrorEvent struct {
	Type  string `json:"type"`
	Error struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

// Recv returns the next translated OpenAI ChatCompletionChunk, or io.EOF upon stream completion.
func (t *AnthropicStreamTranslator) Recv() (*openai.ChatCompletionChunk, error) {
	for {
		if len(t.pending) > 0 {
			chunk := t.pending[0]
			t.pending = t.pending[1:]
			return chunk, nil
		}

		if t.state == stateMessageStopped {
			_ = t.Close()
			return nil, io.EOF
		}

		if err := t.ctx.Err(); err != nil {
			_ = t.Close()
			return nil, err
		}

		eventType, dataPayload, err := t.readNextSSEEvent()
		if err != nil {
			_ = t.Close()
			if errors.Is(err, io.EOF) {
				// If upstream closed cleanly without message_stop after message_delta, flush usage if not yet sent.
				if !t.usageSent && (t.inputTokens > 0 || t.outputTokens > 0) {
					t.enqueueUsageChunk()
					if len(t.pending) > 0 {
						chunk := t.pending[0]
						t.pending = t.pending[1:]
						t.state = stateMessageStopped
						return chunk, nil
					}
				}
				return nil, io.EOF
			}
			if ctxErr := t.ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, err
		}

		if err := t.handleEvent(eventType, dataPayload); err != nil {
			_ = t.Close()
			return nil, err
		}
	}
}

func (t *AnthropicStreamTranslator) readNextSSEEvent() (string, []byte, error) {
	var eventType string
	var dataBuf bytes.Buffer

	for {
		if err := t.ctx.Err(); err != nil {
			return "", nil, err
		}

		line, err := t.reader.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytes.TrimRight(line, "\r\n")
			if len(trimmed) == 0 {
				// Blank line dispatches accumulated SSE event.
				if eventType != "" || dataBuf.Len() > 0 {
					return eventType, dataBuf.Bytes(), nil
				}
				continue
			}
			if bytes.HasPrefix(trimmed, []byte(":")) {
				// SSE comment line; ignore.
				continue
			}
			if bytes.HasPrefix(trimmed, []byte("event:")) {
				eventType = strings.TrimSpace(string(trimmed[len("event:"):]))
			} else if bytes.HasPrefix(trimmed, []byte("data:")) {
				part := bytes.TrimSpace(trimmed[len("data:"):])
				if dataBuf.Len() > 0 {
					dataBuf.WriteByte('\n')
				}
				dataBuf.Write(part)
			}
		}

		if err != nil {
			if errors.Is(err, io.EOF) && (eventType != "" || dataBuf.Len() > 0) {
				return eventType, dataBuf.Bytes(), nil
			}
			return "", nil, err
		}
	}
}

func (t *AnthropicStreamTranslator) handleEvent(eventType string, payload []byte) error {
	if len(payload) == 0 {
		return nil
	}
	if eventType == "" {
		// Fall back to reading "type" from JSON payload if "event:" line was omitted.
		var envelope struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(payload, &envelope); err == nil {
			eventType = envelope.Type
		}
	}

	switch eventType {
	case "message_start":
		var ev anthropicMessageStartEvent
		if err := json.Unmarshal(payload, &ev); err != nil {
			return fmt.Errorf("decode anthropic message_start: %w", err)
		}
		t.state = stateMessageStarted
		if ev.Message.ID != "" {
			t.messageID = ev.Message.ID
		} else {
			t.messageID = fmt.Sprintf("chatcmpl-anth-%d", time.Now().UnixNano())
		}
		if ev.Message.Model != "" {
			t.model = ev.Message.Model
		}
		t.inputTokens = ev.Message.Usage.InputTokens
		if ev.Message.Usage.OutputTokens > 0 {
			t.outputTokens = ev.Message.Usage.OutputTokens
		}

		empty := ""
		t.pending = append(t.pending, &openai.ChatCompletionChunk{
			ID:      t.messageID,
			Object:  "chat.completion.chunk",
			Created: t.created,
			Model:   t.model,
			Choices: []openai.ChunkChoice{
				{
					Index: 0,
					Delta: openai.Delta{
						Role:    "assistant",
						Content: &empty,
					},
					FinishReason: nil,
				},
			},
		})

	case "content_block_start", "content_block_stop", "ping":
		// No OpenAI chunk emitted for block boundaries or keepalive pings.

	case "content_block_delta":
		var ev anthropicContentBlockDeltaEvent
		if err := json.Unmarshal(payload, &ev); err != nil {
			return fmt.Errorf("decode anthropic content_block_delta: %w", err)
		}
		if ev.Delta.Type != "text_delta" || ev.Delta.Text == "" {
			return nil
		}
		t.state = stateStreamingContent
		t.mu.Lock()
		if !t.ttftSet {
			t.ttft = time.Since(t.startTime)
			t.ttftSet = true
		}
		t.mu.Unlock()

		text := ev.Delta.Text
		t.pending = append(t.pending, &openai.ChatCompletionChunk{
			ID:      t.effectiveID(),
			Object:  "chat.completion.chunk",
			Created: t.created,
			Model:   t.model,
			Choices: []openai.ChunkChoice{
				{
					Index: 0,
					Delta: openai.Delta{
						Content: &text,
					},
					FinishReason: nil,
				},
			},
		})

	case "message_delta":
		var ev anthropicMessageDeltaEvent
		if err := json.Unmarshal(payload, &ev); err != nil {
			return fmt.Errorf("decode anthropic message_delta: %w", err)
		}
		t.state = stateMessageDeltaSeen
		if ev.Usage.OutputTokens > 0 {
			t.outputTokens = ev.Usage.OutputTokens
		}
		finishReason := mapAnthropicStopReason(ev.Delta.StopReason)
		t.finishSent = true
		t.pending = append(t.pending, &openai.ChatCompletionChunk{
			ID:      t.effectiveID(),
			Object:  "chat.completion.chunk",
			Created: t.created,
			Model:   t.model,
			Choices: []openai.ChunkChoice{
				{
					Index:        0,
					Delta:        openai.Delta{},
					FinishReason: openai.StringPtr(finishReason),
				},
			},
		})

	case "message_stop":
		if !t.finishSent {
			t.finishSent = true
			t.pending = append(t.pending, &openai.ChatCompletionChunk{
				ID:      t.effectiveID(),
				Object:  "chat.completion.chunk",
				Created: t.created,
				Model:   t.model,
				Choices: []openai.ChunkChoice{
					{
						Index:        0,
						Delta:        openai.Delta{},
						FinishReason: openai.StringPtr("stop"),
					},
				},
			})
		}
		if !t.usageSent {
			t.enqueueUsageChunk()
		}
		t.state = stateMessageStopped

	case "error":
		var ev anthropicErrorEvent
		if err := json.Unmarshal(payload, &ev); err != nil {
			return fmt.Errorf("anthropic stream error: %s", string(payload))
		}
		return fmt.Errorf("anthropic stream error (%s): %s", ev.Error.Type, ev.Error.Message)
	}

	return nil
}

func (t *AnthropicStreamTranslator) enqueueUsageChunk() {
	t.usageSent = true
	usage := &openai.Usage{
		PromptTokens:     t.inputTokens,
		CompletionTokens: t.outputTokens,
		TotalTokens:      t.inputTokens + t.outputTokens,
	}
	t.mu.Lock()
	uCopy := *usage
	t.usage = &uCopy
	t.mu.Unlock()

	t.pending = append(t.pending, &openai.ChatCompletionChunk{
		ID:      t.effectiveID(),
		Object:  "chat.completion.chunk",
		Created: t.created,
		Model:   t.model,
		Choices: []openai.ChunkChoice{},
		Usage:   usage,
	})
}

func (t *AnthropicStreamTranslator) effectiveID() string {
	if t.messageID == "" {
		t.messageID = fmt.Sprintf("chatcmpl-anth-%d", time.Now().UnixNano())
	}
	return t.messageID
}

// Usage returns the combined token usage from message_start (input_tokens) and message_delta (output_tokens).
func (t *AnthropicStreamTranslator) Usage() *openai.Usage {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.usage == nil {
		return nil
	}
	u := *t.usage
	return &u
}

// TTFT returns the measured duration from stream start to the first content_block_delta token.
func (t *AnthropicStreamTranslator) TTFT() time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.ttft
}

// Close closes the underlying Anthropic HTTP response body.
func (t *AnthropicStreamTranslator) Close() error {
	var closeErr error
	t.closeOnce.Do(func() {
		if t.body != nil {
			closeErr = t.body.Close()
		}
	})
	return closeErr
}
