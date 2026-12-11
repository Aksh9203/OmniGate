package provider

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/Aksh9203/omnigate/internal/openai"
)

func TestTranslateOpenAIToAnthropicRequest(t *testing.T) {
	temp := 0.7
	topP := 0.9
	maxTok := 512

	req := &openai.ChatCompletionRequest{
		Model: "claude-3-5-haiku-20241022",
		Messages: []openai.Message{
			{Role: "system", Content: openai.StringContent("You are concise.")},
			{Role: "system", Content: openai.StringContent("Answer in English.")},
			{Role: "user", Content: openai.StringContent("Hi Claude")},
			{Role: "assistant", Content: openai.StringContent("Hello!")},
			{Role: "user", Content: openai.StringContent("Summarize Go.")},
		},
		MaxTokens:   &maxTok,
		Temperature: &temp,
		TopP:        &topP,
		Stop:        openai.StopSequences{"STOP", "END"},
		Stream:      true,
	}

	anthReq, err := TranslateOpenAIToAnthropicRequest(req, true)
	if err != nil {
		t.Fatalf("TranslateOpenAIToAnthropicRequest failed: %v", err)
	}

	if anthReq.Model != "claude-3-5-haiku-20241022" {
		t.Fatalf("unexpected model: %q", anthReq.Model)
	}
	if anthReq.System != "You are concise.\n\nAnswer in English." {
		t.Fatalf("unexpected system prompt: %q", anthReq.System)
	}
	if len(anthReq.Messages) != 3 {
		t.Fatalf("expected 3 non-system messages, got %d", len(anthReq.Messages))
	}
	if anthReq.Messages[0].Role != "user" || anthReq.Messages[0].Content != "Hi Claude" {
		t.Fatalf("unexpected first message: %+v", anthReq.Messages[0])
	}
	if anthReq.MaxTokens != 512 {
		t.Fatalf("expected max_tokens=512, got %d", anthReq.MaxTokens)
	}
	if !anthReq.Stream {
		t.Fatalf("expected stream=true")
	}
	if len(anthReq.StopSequences) != 2 || anthReq.StopSequences[0] != "STOP" {
		t.Fatalf("unexpected stop_sequences: %v", anthReq.StopSequences)
	}
}

func TestTranslateAnthropicToOpenAIResponse(t *testing.T) {
	anthResp := &AnthropicResponse{
		ID:    "msg_01ABC",
		Type:  "message",
		Role:  "assistant",
		Model: "claude-3-5-haiku-20241022",
		Content: []AnthropicContentBlock{
			{Type: "text", Text: "Hello "},
			{Type: "text", Text: "world!"},
		},
		StopReason: "max_tokens",
		Usage: AnthropicUsage{
			InputTokens:  42,
			OutputTokens: 18,
		},
	}

	resp := TranslateAnthropicToOpenAIResponse(anthResp)
	if resp.ID != "msg_01ABC" {
		t.Fatalf("unexpected ID: %q", resp.ID)
	}
	if len(resp.Choices) != 1 {
		t.Fatalf("expected 1 choice, got %d", len(resp.Choices))
	}
	if got := resp.Choices[0].Message.Content.Text(); got != "Hello world!" {
		t.Fatalf("unexpected message content: %q", got)
	}
	if resp.Choices[0].FinishReason == nil || *resp.Choices[0].FinishReason != "length" {
		t.Fatalf("expected finish_reason=length for max_tokens, got %v", resp.Choices[0].FinishReason)
	}
	if resp.Usage == nil || resp.Usage.PromptTokens != 42 || resp.Usage.CompletionTokens != 18 || resp.Usage.TotalTokens != 60 {
		t.Fatalf("unexpected usage: %+v", resp.Usage)
	}
}

func TestAnthropicSSEStateMachineCombinesUsage(t *testing.T) {
	ssePayload := strings.Join([]string{
		`event: message_start`,
		`data: {"type":"message_start","message":{"id":"msg_stream_99","type":"message","role":"assistant","model":"claude-3-5-haiku-20241022","content":[],"usage":{"input_tokens":127,"output_tokens":1}}}`,
		``,
		`event: content_block_start`,
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
		``,
		`event: ping`,
		`data: {"type":"ping"}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Omni"}}`,
		``,
		`event: content_block_delta`,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Gate"}}`,
		``,
		`event: content_block_stop`,
		`data: {"type":"content_block_stop","index":0}`,
		``,
		`event: message_delta`,
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":34}}`,
		``,
		`event: message_stop`,
		`data: {"type":"message_stop"}`,
		``,
	}, "\n")

	start := time.Now().Add(-5 * time.Millisecond)
	translator := NewAnthropicStreamTranslator(
		context.Background(),
		io.NopCloser(strings.NewReader(ssePayload)),
		"fallback-model",
		start,
	)
	defer translator.Close()

	var chunks []*openai.ChatCompletionChunk
	for {
		ch, err := translator.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv failed: %v", err)
		}
		chunks = append(chunks, ch)
	}

	// Expected chunks:
	// 0: role="assistant" (from message_start)
	// 1: delta.content="Omni"
	// 2: delta.content="Gate"
	// 3: finish_reason="stop" (from message_delta)
	// 4: final usage chunk (choices: [], usage: prompt=127, completion=34, total=161)
	if len(chunks) != 5 {
		t.Fatalf("expected 5 translated OpenAI chunks, got %d", len(chunks))
	}

	if chunks[0].ID != "msg_stream_99" || chunks[0].Model != "claude-3-5-haiku-20241022" {
		t.Fatalf("unexpected chunk[0] metadata: %+v", chunks[0])
	}
	if chunks[0].Choices[0].Delta.Role != "assistant" {
		t.Fatalf("expected role=assistant in chunk[0], got %q", chunks[0].Choices[0].Delta.Role)
	}

	var combined strings.Builder
	for _, ch := range chunks {
		for _, choice := range ch.Choices {
			if choice.Delta.Content != nil {
				combined.WriteString(*choice.Delta.Content)
			}
		}
	}
	if combined.String() != "OmniGate" {
		t.Fatalf("expected combined text %q, got %q", "OmniGate", combined.String())
	}

	if chunks[3].Choices[0].FinishReason == nil || *chunks[3].Choices[0].FinishReason != "stop" {
		t.Fatalf("expected finish_reason=stop in chunk[3], got %+v", chunks[3].Choices[0].FinishReason)
	}

	finalChunk := chunks[4]
	if len(finalChunk.Choices) != 0 {
		t.Fatalf("expected empty choices in final usage chunk, got %d", len(finalChunk.Choices))
	}
	if finalChunk.Usage == nil {
		t.Fatalf("expected non-nil usage in final chunk")
	}
	if finalChunk.Usage.PromptTokens != 127 {
		t.Fatalf("expected prompt_tokens=127 from message_start, got %d", finalChunk.Usage.PromptTokens)
	}
	if finalChunk.Usage.CompletionTokens != 34 {
		t.Fatalf("expected completion_tokens=34 from message_delta, got %d", finalChunk.Usage.CompletionTokens)
	}
	if finalChunk.Usage.TotalTokens != 161 {
		t.Fatalf("expected total_tokens=161, got %d", finalChunk.Usage.TotalTokens)
	}

	readerUsage := translator.Usage()
	if readerUsage == nil || readerUsage.PromptTokens != 127 || readerUsage.CompletionTokens != 34 || readerUsage.TotalTokens != 161 {
		t.Fatalf("unexpected translator.Usage(): %+v", readerUsage)
	}
	if translator.TTFT() <= 0 {
		t.Fatalf("expected positive TTFT measurement, got %s", translator.TTFT())
	}
}

func TestAnthropicSSEErrorEvent(t *testing.T) {
	ssePayload := "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded\"}}\n\n"
	translator := NewAnthropicStreamTranslator(
		context.Background(),
		io.NopCloser(strings.NewReader(ssePayload)),
		"claude-3-5-haiku-20241022",
		time.Now(),
	)
	defer translator.Close()

	_, err := translator.Recv()
	if err == nil {
		t.Fatal("expected error from Anthropic error event")
	}
	if !strings.Contains(err.Error(), "overloaded_error") {
		t.Fatalf("unexpected error: %v", err)
	}
}
