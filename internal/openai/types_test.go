package openai

import (
	"encoding/json"
	"testing"
)

func TestChatCompletionRequestPreservesUnknownFields(t *testing.T) {
	raw := `{
		"model": "smart-fast",
		"messages": [
			{"role": "system", "content": "You are helpful.", "cache_control": {"type": "ephemeral"}},
			{"role": "user", "content": [{"type": "text", "text": "Hello"}, {"type": "text", "text": "world"}]}
		],
		"stream": true,
		"stop": "END",
		"seed": 42,
		"response_format": {"type": "json_object"}
	}`

	var req ChatCompletionRequest
	if err := json.Unmarshal([]byte(raw), &req); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}

	if req.Model != "smart-fast" {
		t.Fatalf("expected model smart-fast, got %q", req.Model)
	}
	if len(req.Stop) != 1 || req.Stop[0] != "END" {
		t.Fatalf("expected stop [END], got %v", req.Stop)
	}
	if got := req.Messages[1].Content.Text(); got != "Hello\nworld" {
		t.Fatalf("unexpected extracted multimodal text: %q", got)
	}
	if _, ok := req.Extra["seed"]; !ok {
		t.Fatalf("expected unknown field 'seed' preserved in Extra")
	}
	if _, ok := req.Extra["response_format"]; !ok {
		t.Fatalf("expected unknown field 'response_format' preserved in Extra")
	}
	if _, ok := req.Messages[0].Extra["cache_control"]; !ok {
		t.Fatalf("expected unknown message field 'cache_control' preserved")
	}

	encoded, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("Marshal failed: %v", err)
	}

	var roundTrip map[string]any
	if err := json.Unmarshal(encoded, &roundTrip); err != nil {
		t.Fatalf("re-unmarshal failed: %v", err)
	}
	if roundTrip["seed"] != float64(42) {
		t.Fatalf("expected seed=42 after round trip, got %v", roundTrip["seed"])
	}
	if roundTrip["response_format"] == nil {
		t.Fatalf("expected response_format after round trip")
	}
}

func TestChatCompletionChunkUsageRoundTrip(t *testing.T) {
	chunk := ChatCompletionChunk{
		ID:      "chatcmpl-123",
		Object:  "chat.completion.chunk",
		Created: 1700000000,
		Model:   "gpt-4o-mini",
		Choices: []ChunkChoice{},
		Usage: &Usage{
			PromptTokens:     15,
			CompletionTokens: 25,
			TotalTokens:      40,
		},
	}

	b, err := json.Marshal(chunk)
	if err != nil {
		t.Fatalf("Marshal failed: %v", err)
	}
	var decoded ChatCompletionChunk
	if err := json.Unmarshal(b, &decoded); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}
	if decoded.Usage == nil || decoded.Usage.PromptTokens != 15 || decoded.Usage.CompletionTokens != 25 || decoded.Usage.TotalTokens != 40 {
		t.Fatalf("unexpected decoded usage: %+v", decoded.Usage)
	}
}
