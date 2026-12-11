package openai

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
)

// Convenient type aliases matching canonical OpenAI terminology.
type (
	Request     = ChatCompletionRequest
	Response    = ChatCompletionResponse
	StreamChunk = ChatCompletionChunk
)

// StopSequences supports OpenAI's union type for "stop": string | []string | null.
type StopSequences []string

// UnmarshalJSON decodes either a single JSON string or a JSON array of strings.
func (s *StopSequences) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*s = nil
		return nil
	}
	if trimmed[0] == '"' {
		var single string
		if err := json.Unmarshal(trimmed, &single); err != nil {
			return err
		}
		*s = StopSequences{single}
		return nil
	}
	var multi []string
	if err := json.Unmarshal(trimmed, &multi); err != nil {
		return err
	}
	*s = StopSequences(multi)
	return nil
}

// MarshalJSON encodes StopSequences as a JSON array of strings.
func (s StopSequences) MarshalJSON() ([]byte, error) {
	if len(s) == 0 {
		return []byte("null"), nil
	}
	return json.Marshal([]string(s))
}

// MessageContent preserves either a plain string or a multimodal content-part array.
type MessageContent struct {
	Raw json.RawMessage
}

// StringContent creates a MessageContent containing a JSON-encoded string.
func StringContent(s string) MessageContent {
	b, _ := json.Marshal(s)
	return MessageContent{Raw: b}
}

// UnmarshalJSON stores the raw JSON representation of message content.
func (c *MessageContent) UnmarshalJSON(data []byte) error {
	if len(data) == 0 {
		c.Raw = nil
		return nil
	}
	c.Raw = append(json.RawMessage(nil), data...)
	return nil
}

// MarshalJSON outputs the stored raw JSON or null if unset.
func (c MessageContent) MarshalJSON() ([]byte, error) {
	if len(c.Raw) == 0 {
		return []byte("null"), nil
	}
	return c.Raw, nil
}

// Text extracts plain text from either a JSON string or an array of {"type":"text","text":"..."} parts.
func (c MessageContent) Text() string {
	trimmed := bytes.TrimSpace(c.Raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return s
		}
		return ""
	}
	if trimmed[0] == '[' {
		var parts []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if err := json.Unmarshal(trimmed, &parts); err == nil {
			var sb strings.Builder
			for _, p := range parts {
				if p.Type == "text" || p.Text != "" {
					if sb.Len() > 0 {
						sb.WriteString("\n")
					}
					sb.WriteString(p.Text)
				}
			}
			return sb.String()
		}
	}
	return string(trimmed)
}

// StreamOptions mirrors OpenAI's stream_options object.
type StreamOptions struct {
	IncludeUsage bool                       `json:"include_usage,omitempty"`
	Extra        map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON preserves unknown fields in StreamOptions.
func (s *StreamOptions) UnmarshalJSON(data []byte) error {
	rawMap, err := unmarshalObject(data)
	if err != nil {
		return err
	}
	if v, ok := rawMap["include_usage"]; ok {
		if err := json.Unmarshal(v, &s.IncludeUsage); err != nil {
			return err
		}
		delete(rawMap, "include_usage")
	}
	s.Extra = nilIfEmpty(rawMap)
	return nil
}

// MarshalJSON preserves unknown fields in StreamOptions.
func (s StreamOptions) MarshalJSON() ([]byte, error) {
	out := cloneRawMap(s.Extra)
	if s.IncludeUsage {
		setJSONField(out, "include_usage", s.IncludeUsage)
	}
	return json.Marshal(out)
}

// Message represents a chat message in OpenAI /v1/chat/completions.
type Message struct {
	Role       string                     `json:"role"`
	Content    MessageContent             `json:"content"`
	Name       string                     `json:"name,omitempty"`
	ToolCallID string                     `json:"tool_call_id,omitempty"`
	ToolCalls  json.RawMessage            `json:"tool_calls,omitempty"`
	Extra      map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON preserves unknown fields in Message.
func (m *Message) UnmarshalJSON(data []byte) error {
	rawMap, err := unmarshalObject(data)
	if err != nil {
		return err
	}
	if err := takeField(rawMap, "role", &m.Role); err != nil {
		return err
	}
	if v, ok := rawMap["content"]; ok {
		if err := m.Content.UnmarshalJSON(v); err != nil {
			return err
		}
		delete(rawMap, "content")
	}
	if err := takeField(rawMap, "name", &m.Name); err != nil {
		return err
	}
	if err := takeField(rawMap, "tool_call_id", &m.ToolCallID); err != nil {
		return err
	}
	if v, ok := rawMap["tool_calls"]; ok {
		m.ToolCalls = append(json.RawMessage(nil), v...)
		delete(rawMap, "tool_calls")
	}
	m.Extra = nilIfEmpty(rawMap)
	return nil
}

// MarshalJSON preserves unknown fields in Message.
func (m Message) MarshalJSON() ([]byte, error) {
	out := cloneRawMap(m.Extra)
	setJSONField(out, "role", m.Role)
	if len(m.Content.Raw) > 0 {
		out["content"] = m.Content.Raw
	} else {
		out["content"] = json.RawMessage(`""`)
	}
	if m.Name != "" {
		setJSONField(out, "name", m.Name)
	}
	if m.ToolCallID != "" {
		setJSONField(out, "tool_call_id", m.ToolCallID)
	}
	if len(m.ToolCalls) > 0 {
		out["tool_calls"] = m.ToolCalls
	}
	return json.Marshal(out)
}

// ChatCompletionRequest is the canonical OpenAI /v1/chat/completions request.
type ChatCompletionRequest struct {
	Model               string                     `json:"model"`
	Messages            []Message                  `json:"messages"`
	Temperature         *float64                   `json:"temperature,omitempty"`
	TopP                *float64                   `json:"top_p,omitempty"`
	N                   *int                       `json:"n,omitempty"`
	Stream              bool                       `json:"stream,omitempty"`
	StreamOptions       *StreamOptions             `json:"stream_options,omitempty"`
	Stop                StopSequences              `json:"stop,omitempty"`
	MaxTokens           *int                       `json:"max_tokens,omitempty"`
	MaxCompletionTokens *int                       `json:"max_completion_tokens,omitempty"`
	PresencePenalty     *float64                   `json:"presence_penalty,omitempty"`
	FrequencyPenalty    *float64                   `json:"frequency_penalty,omitempty"`
	User                string                     `json:"user,omitempty"`
	Extra               map[string]json.RawMessage `json:"-"`
}

// EffectiveMaxTokens returns max_completion_tokens if set, otherwise max_tokens.
func (r *ChatCompletionRequest) EffectiveMaxTokens() (int, bool) {
	if r.MaxCompletionTokens != nil && *r.MaxCompletionTokens > 0 {
		return *r.MaxCompletionTokens, true
	}
	if r.MaxTokens != nil && *r.MaxTokens > 0 {
		return *r.MaxTokens, true
	}
	return 0, false
}

// Clone creates a deep copy safe for mutation by provider adapters.
func (r *ChatCompletionRequest) Clone() *ChatCompletionRequest {
	if r == nil {
		return nil
	}
	cp := *r
	if r.Messages != nil {
		cp.Messages = make([]Message, len(r.Messages))
		for i, m := range r.Messages {
			mc := m
			if len(m.Content.Raw) > 0 {
				mc.Content.Raw = append(json.RawMessage(nil), m.Content.Raw...)
			}
			if len(m.ToolCalls) > 0 {
				mc.ToolCalls = append(json.RawMessage(nil), m.ToolCalls...)
			}
			mc.Extra = cloneRawMap(m.Extra)
			cp.Messages[i] = mc
		}
	}
	if r.StreamOptions != nil {
		so := *r.StreamOptions
		so.Extra = cloneRawMap(r.StreamOptions.Extra)
		cp.StreamOptions = &so
	}
	if r.Stop != nil {
		cp.Stop = append(StopSequences(nil), r.Stop...)
	}
	cp.Temperature = clonePtr(r.Temperature)
	cp.TopP = clonePtr(r.TopP)
	cp.N = clonePtr(r.N)
	cp.MaxTokens = clonePtr(r.MaxTokens)
	cp.MaxCompletionTokens = clonePtr(r.MaxCompletionTokens)
	cp.PresencePenalty = clonePtr(r.PresencePenalty)
	cp.FrequencyPenalty = clonePtr(r.FrequencyPenalty)
	cp.Extra = cloneRawMap(r.Extra)
	return &cp
}

// UnmarshalJSON preserves all unknown top-level fields in Extra.
func (r *ChatCompletionRequest) UnmarshalJSON(data []byte) error {
	rawMap, err := unmarshalObject(data)
	if err != nil {
		return err
	}
	if err := takeField(rawMap, "model", &r.Model); err != nil {
		return err
	}
	if err := takeField(rawMap, "messages", &r.Messages); err != nil {
		return err
	}
	if err := takeField(rawMap, "temperature", &r.Temperature); err != nil {
		return err
	}
	if err := takeField(rawMap, "top_p", &r.TopP); err != nil {
		return err
	}
	if err := takeField(rawMap, "n", &r.N); err != nil {
		return err
	}
	if err := takeField(rawMap, "stream", &r.Stream); err != nil {
		return err
	}
	if err := takeField(rawMap, "stream_options", &r.StreamOptions); err != nil {
		return err
	}
	if err := takeField(rawMap, "stop", &r.Stop); err != nil {
		return err
	}
	if err := takeField(rawMap, "max_tokens", &r.MaxTokens); err != nil {
		return err
	}
	if err := takeField(rawMap, "max_completion_tokens", &r.MaxCompletionTokens); err != nil {
		return err
	}
	if err := takeField(rawMap, "presence_penalty", &r.PresencePenalty); err != nil {
		return err
	}
	if err := takeField(rawMap, "frequency_penalty", &r.FrequencyPenalty); err != nil {
		return err
	}
	if err := takeField(rawMap, "user", &r.User); err != nil {
		return err
	}
	r.Extra = nilIfEmpty(rawMap)
	return nil
}

// MarshalJSON emits all typed fields plus any preserved unknown fields in Extra.
func (r ChatCompletionRequest) MarshalJSON() ([]byte, error) {
	out := cloneRawMap(r.Extra)
	if r.Model != "" {
		setJSONField(out, "model", r.Model)
	}
	if r.Messages != nil {
		setJSONField(out, "messages", r.Messages)
	}
	if r.Temperature != nil {
		setJSONField(out, "temperature", r.Temperature)
	}
	if r.TopP != nil {
		setJSONField(out, "top_p", r.TopP)
	}
	if r.N != nil {
		setJSONField(out, "n", r.N)
	}
	if r.Stream {
		setJSONField(out, "stream", r.Stream)
	}
	if r.StreamOptions != nil {
		setJSONField(out, "stream_options", r.StreamOptions)
	}
	if len(r.Stop) > 0 {
		setJSONField(out, "stop", r.Stop)
	}
	if r.MaxTokens != nil {
		setJSONField(out, "max_tokens", r.MaxTokens)
	}
	if r.MaxCompletionTokens != nil {
		setJSONField(out, "max_completion_tokens", r.MaxCompletionTokens)
	}
	if r.PresencePenalty != nil {
		setJSONField(out, "presence_penalty", r.PresencePenalty)
	}
	if r.FrequencyPenalty != nil {
		setJSONField(out, "frequency_penalty", r.FrequencyPenalty)
	}
	if r.User != "" {
		setJSONField(out, "user", r.User)
	}
	return json.Marshal(out)
}

// Usage reports token consumption for a completion.
type Usage struct {
	PromptTokens     int                        `json:"prompt_tokens"`
	CompletionTokens int                        `json:"completion_tokens"`
	TotalTokens      int                        `json:"total_tokens"`
	Extra            map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON preserves unknown fields in Usage (e.g. prompt_tokens_details).
func (u *Usage) UnmarshalJSON(data []byte) error {
	rawMap, err := unmarshalObject(data)
	if err != nil {
		return err
	}
	if err := takeField(rawMap, "prompt_tokens", &u.PromptTokens); err != nil {
		return err
	}
	if err := takeField(rawMap, "completion_tokens", &u.CompletionTokens); err != nil {
		return err
	}
	if err := takeField(rawMap, "total_tokens", &u.TotalTokens); err != nil {
		return err
	}
	u.Extra = nilIfEmpty(rawMap)
	return nil
}

// MarshalJSON preserves unknown fields in Usage.
func (u Usage) MarshalJSON() ([]byte, error) {
	out := cloneRawMap(u.Extra)
	setJSONField(out, "prompt_tokens", u.PromptTokens)
	setJSONField(out, "completion_tokens", u.CompletionTokens)
	setJSONField(out, "total_tokens", u.TotalTokens)
	return json.Marshal(out)
}

// Choice represents a single non-streaming completion choice.
type Choice struct {
	Index        int                        `json:"index"`
	Message      Message                    `json:"message"`
	FinishReason *string                    `json:"finish_reason"`
	Logprobs     json.RawMessage            `json:"logprobs,omitempty"`
	Extra        map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON preserves unknown fields in Choice.
func (c *Choice) UnmarshalJSON(data []byte) error {
	rawMap, err := unmarshalObject(data)
	if err != nil {
		return err
	}
	if err := takeField(rawMap, "index", &c.Index); err != nil {
		return err
	}
	if err := takeField(rawMap, "message", &c.Message); err != nil {
		return err
	}
	if err := takeField(rawMap, "finish_reason", &c.FinishReason); err != nil {
		return err
	}
	if v, ok := rawMap["logprobs"]; ok {
		c.Logprobs = append(json.RawMessage(nil), v...)
		delete(rawMap, "logprobs")
	}
	c.Extra = nilIfEmpty(rawMap)
	return nil
}

// MarshalJSON preserves unknown fields in Choice.
func (c Choice) MarshalJSON() ([]byte, error) {
	out := cloneRawMap(c.Extra)
	setJSONField(out, "index", c.Index)
	setJSONField(out, "message", c.Message)
	setJSONField(out, "finish_reason", c.FinishReason)
	if len(c.Logprobs) > 0 {
		out["logprobs"] = c.Logprobs
	}
	return json.Marshal(out)
}

// ChatCompletionResponse is the canonical non-streaming OpenAI completion response.
type ChatCompletionResponse struct {
	ID                string                     `json:"id"`
	Object            string                     `json:"object"`
	Created           int64                      `json:"created"`
	Model             string                     `json:"model"`
	SystemFingerprint string                     `json:"system_fingerprint,omitempty"`
	Choices           []Choice                   `json:"choices"`
	Usage             *Usage                     `json:"usage,omitempty"`
	Extra             map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON preserves unknown fields in ChatCompletionResponse.
func (r *ChatCompletionResponse) UnmarshalJSON(data []byte) error {
	rawMap, err := unmarshalObject(data)
	if err != nil {
		return err
	}
	if err := takeField(rawMap, "id", &r.ID); err != nil {
		return err
	}
	if err := takeField(rawMap, "object", &r.Object); err != nil {
		return err
	}
	if err := takeField(rawMap, "created", &r.Created); err != nil {
		return err
	}
	if err := takeField(rawMap, "model", &r.Model); err != nil {
		return err
	}
	if err := takeField(rawMap, "system_fingerprint", &r.SystemFingerprint); err != nil {
		return err
	}
	if err := takeField(rawMap, "choices", &r.Choices); err != nil {
		return err
	}
	if err := takeField(rawMap, "usage", &r.Usage); err != nil {
		return err
	}
	r.Extra = nilIfEmpty(rawMap)
	return nil
}

// MarshalJSON preserves unknown fields in ChatCompletionResponse.
func (r ChatCompletionResponse) MarshalJSON() ([]byte, error) {
	out := cloneRawMap(r.Extra)
	setJSONField(out, "id", r.ID)
	setJSONField(out, "object", r.Object)
	setJSONField(out, "created", r.Created)
	setJSONField(out, "model", r.Model)
	if r.SystemFingerprint != "" {
		setJSONField(out, "system_fingerprint", r.SystemFingerprint)
	}
	if r.Choices == nil {
		setJSONField(out, "choices", []Choice{})
	} else {
		setJSONField(out, "choices", r.Choices)
	}
	if r.Usage != nil {
		setJSONField(out, "usage", r.Usage)
	}
	return json.Marshal(out)
}

// Delta represents incremental token output inside a streaming SSE chunk.
type Delta struct {
	Role      string                     `json:"role,omitempty"`
	Content   *string                    `json:"content,omitempty"`
	ToolCalls json.RawMessage            `json:"tool_calls,omitempty"`
	Extra     map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON preserves unknown fields in Delta.
func (d *Delta) UnmarshalJSON(data []byte) error {
	rawMap, err := unmarshalObject(data)
	if err != nil {
		return err
	}
	if err := takeField(rawMap, "role", &d.Role); err != nil {
		return err
	}
	if err := takeField(rawMap, "content", &d.Content); err != nil {
		return err
	}
	if v, ok := rawMap["tool_calls"]; ok {
		d.ToolCalls = append(json.RawMessage(nil), v...)
		delete(rawMap, "tool_calls")
	}
	d.Extra = nilIfEmpty(rawMap)
	return nil
}

// MarshalJSON preserves unknown fields in Delta.
func (d Delta) MarshalJSON() ([]byte, error) {
	out := cloneRawMap(d.Extra)
	if d.Role != "" {
		setJSONField(out, "role", d.Role)
	}
	if d.Content != nil {
		setJSONField(out, "content", *d.Content)
	}
	if len(d.ToolCalls) > 0 {
		out["tool_calls"] = d.ToolCalls
	}
	return json.Marshal(out)
}

// ChunkChoice represents one choice inside an OpenAI streaming SSE chunk.
type ChunkChoice struct {
	Index        int                        `json:"index"`
	Delta        Delta                      `json:"delta"`
	FinishReason *string                    `json:"finish_reason"`
	Logprobs     json.RawMessage            `json:"logprobs,omitempty"`
	Extra        map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON preserves unknown fields in ChunkChoice.
func (c *ChunkChoice) UnmarshalJSON(data []byte) error {
	rawMap, err := unmarshalObject(data)
	if err != nil {
		return err
	}
	if err := takeField(rawMap, "index", &c.Index); err != nil {
		return err
	}
	if err := takeField(rawMap, "delta", &c.Delta); err != nil {
		return err
	}
	if err := takeField(rawMap, "finish_reason", &c.FinishReason); err != nil {
		return err
	}
	if v, ok := rawMap["logprobs"]; ok {
		c.Logprobs = append(json.RawMessage(nil), v...)
		delete(rawMap, "logprobs")
	}
	c.Extra = nilIfEmpty(rawMap)
	return nil
}

// MarshalJSON preserves unknown fields in ChunkChoice.
func (c ChunkChoice) MarshalJSON() ([]byte, error) {
	out := cloneRawMap(c.Extra)
	setJSONField(out, "index", c.Index)
	setJSONField(out, "delta", c.Delta)
	setJSONField(out, "finish_reason", c.FinishReason)
	if len(c.Logprobs) > 0 {
		out["logprobs"] = c.Logprobs
	}
	return json.Marshal(out)
}

// ChatCompletionChunk is a single SSE event payload for /v1/chat/completions.
type ChatCompletionChunk struct {
	ID                string                     `json:"id"`
	Object            string                     `json:"object"`
	Created           int64                      `json:"created"`
	Model             string                     `json:"model"`
	SystemFingerprint string                     `json:"system_fingerprint,omitempty"`
	Choices           []ChunkChoice              `json:"choices"`
	Usage             *Usage                     `json:"usage,omitempty"`
	Extra             map[string]json.RawMessage `json:"-"`
}

// HasContentToken reports whether this chunk carries non-empty delta text or tool calls.
func (c *ChatCompletionChunk) HasContentToken() bool {
	if c == nil {
		return false
	}
	for _, ch := range c.Choices {
		if ch.Delta.Content != nil && *ch.Delta.Content != "" {
			return true
		}
		if len(ch.Delta.ToolCalls) > 0 {
			return true
		}
	}
	return false
}

// UnmarshalJSON preserves unknown fields in ChatCompletionChunk.
func (c *ChatCompletionChunk) UnmarshalJSON(data []byte) error {
	rawMap, err := unmarshalObject(data)
	if err != nil {
		return err
	}
	if err := takeField(rawMap, "id", &c.ID); err != nil {
		return err
	}
	if err := takeField(rawMap, "object", &c.Object); err != nil {
		return err
	}
	if err := takeField(rawMap, "created", &c.Created); err != nil {
		return err
	}
	if err := takeField(rawMap, "model", &c.Model); err != nil {
		return err
	}
	if err := takeField(rawMap, "system_fingerprint", &c.SystemFingerprint); err != nil {
		return err
	}
	if err := takeField(rawMap, "choices", &c.Choices); err != nil {
		return err
	}
	if err := takeField(rawMap, "usage", &c.Usage); err != nil {
		return err
	}
	c.Extra = nilIfEmpty(rawMap)
	return nil
}

// MarshalJSON preserves unknown fields in ChatCompletionChunk.
func (c ChatCompletionChunk) MarshalJSON() ([]byte, error) {
	out := cloneRawMap(c.Extra)
	setJSONField(out, "id", c.ID)
	setJSONField(out, "object", c.Object)
	setJSONField(out, "created", c.Created)
	setJSONField(out, "model", c.Model)
	if c.SystemFingerprint != "" {
		setJSONField(out, "system_fingerprint", c.SystemFingerprint)
	}
	if c.Choices == nil {
		setJSONField(out, "choices", []ChunkChoice{})
	} else {
		setJSONField(out, "choices", c.Choices)
	}
	if c.Usage != nil {
		setJSONField(out, "usage", c.Usage)
	}
	return json.Marshal(out)
}

// ErrorResponse matches OpenAI's standard error envelope.
type ErrorResponse struct {
	Error APIError `json:"error"`
}

// APIError is the nested error object in ErrorResponse.
type APIError struct {
	Message string  `json:"message"`
	Type    string  `json:"type"`
	Param   *string `json:"param"`
	Code    *string `json:"code"`
}

// NewErrorResponse constructs an OpenAI-compatible ErrorResponse.
func NewErrorResponse(message, errType, code string) ErrorResponse {
	var codePtr *string
	if code != "" {
		c := code
		codePtr = &c
	}
	return ErrorResponse{
		Error: APIError{
			Message: message,
			Type:    errType,
			Code:    codePtr,
		},
	}
}

// StringPtr returns a pointer to s.
func StringPtr(s string) *string {
	return &s
}

func unmarshalObject(data []byte) (map[string]json.RawMessage, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	if m == nil {
		m = make(map[string]json.RawMessage)
	}
	return m, nil
}

func takeField(m map[string]json.RawMessage, key string, dst any) error {
	raw, ok := m[key]
	if !ok {
		return nil
	}
	delete(m, key)
	if len(bytes.TrimSpace(raw)) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("field %q: %w", key, err)
	}
	return nil
}

func setJSONField(m map[string]json.RawMessage, key string, val any) {
	b, err := json.Marshal(val)
	if err != nil {
		return
	}
	m[key] = b
}

func cloneRawMap(src map[string]json.RawMessage) map[string]json.RawMessage {
	dst := make(map[string]json.RawMessage, len(src)+8)
	maps.Copy(dst, src)
	return dst
}

func nilIfEmpty(m map[string]json.RawMessage) map[string]json.RawMessage {
	if len(m) == 0 {
		return nil
	}
	return m
}

func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
