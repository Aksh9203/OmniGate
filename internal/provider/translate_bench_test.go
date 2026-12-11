package provider

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/Aksh9203/omnigate/internal/openai"
)

func buildAnthropicSSEFixture(numTokens int) []byte {
	var sb strings.Builder
	sb.WriteString("event: message_start\n")
	sb.WriteString(`data: {"type":"message_start","message":{"id":"msg_bench_1","type":"message","role":"assistant","model":"claude-3-5-haiku-20241022","content":[],"usage":{"input_tokens":64,"output_tokens":1}}}` + "\n\n")
	sb.WriteString("event: content_block_start\n")
	sb.WriteString(`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}` + "\n\n")
	for i := 0; i < numTokens; i++ {
		sb.WriteString("event: content_block_delta\n")
		fmt.Fprintf(&sb, `data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":" tok%d"}}`+"\n\n", i)
	}
	sb.WriteString("event: content_block_stop\n")
	sb.WriteString(`data: {"type":"content_block_stop","index":0}` + "\n\n")
	sb.WriteString("event: message_delta\n")
	fmt.Fprintf(&sb, `data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":%d}}`+"\n\n", numTokens)
	sb.WriteString("event: message_stop\n")
	sb.WriteString(`data: {"type":"message_stop"}` + "\n\n")
	return []byte(sb.String())
}

func buildOpenAISSEFixture(numTokens int) []byte {
	var sb strings.Builder
	sb.WriteString(`data: {"id":"chatcmpl-bench","object":"chat.completion.chunk","created":1700000000,"model":"gpt-4o-mini","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}` + "\n\n")
	for i := 0; i < numTokens; i++ {
		fmt.Fprintf(&sb, `data: {"id":"chatcmpl-bench","object":"chat.completion.chunk","created":1700000000,"model":"gpt-4o-mini","choices":[{"index":0,"delta":{"content":" tok%d"},"finish_reason":null}]}`+"\n\n", i)
	}
	sb.WriteString(`data: {"id":"chatcmpl-bench","object":"chat.completion.chunk","created":1700000000,"model":"gpt-4o-mini","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\n")
	fmt.Fprintf(&sb, `data: {"id":"chatcmpl-bench","object":"chat.completion.chunk","created":1700000000,"model":"gpt-4o-mini","choices":[],"usage":{"prompt_tokens":64,"completion_tokens":%d,"total_tokens":%d}}`+"\n\n", numTokens, 64+numTokens)
	sb.WriteString("data: [DONE]\n\n")
	return []byte(sb.String())
}

// BenchmarkAnthropicSSETranslation measures end-to-end Anthropic -> OpenAI SSE state-machine
// translation throughput (chunks/sec) and allocations per stream.
func BenchmarkAnthropicSSETranslation(b *testing.B) {
	const tokensPerStream = 50
	fixture := buildAnthropicSSEFixture(tokensPerStream)
	ctx := context.Background()

	var totalChunks int64
	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()

	for i := 0; i < b.N; i++ {
		tr := NewAnthropicStreamTranslator(ctx, io.NopCloser(bytes.NewReader(fixture)), "claude-3-5-haiku-20241022", start)
		for {
			ch, err := tr.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				b.Fatalf("Recv failed: %v", err)
			}
			if _, err := json.Marshal(ch); err != nil {
				b.Fatalf("Marshal chunk failed: %v", err)
			}
			totalChunks++
		}
		_ = tr.Close()
	}

	elapsed := b.Elapsed()
	if elapsed > 0 {
		b.ReportMetric(float64(totalChunks)/elapsed.Seconds(), "chunks/sec")
	}
}

// BenchmarkAnthropicRequestTranslation measures OpenAI -> Anthropic request translation + JSON serialization.
func BenchmarkAnthropicRequestTranslation(b *testing.B) {
	temp := 0.2
	maxTok := 512
	req := &openai.ChatCompletionRequest{
		Model: "claude-3-5-haiku-20241022",
		Messages: []openai.Message{
			{Role: "system", Content: openai.StringContent("You are an OmniGate routing benchmark assistant.")},
			{Role: "user", Content: openai.StringContent("Summarize how Go net/http transports reuse keep-alive connections.")},
		},
		Temperature: &temp,
		MaxTokens:   &maxTok,
		Stop:        openai.StopSequences{"END"},
		Stream:      true,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		anthReq, err := TranslateOpenAIToAnthropicRequest(req, true)
		if err != nil {
			b.Fatalf("translate failed: %v", err)
		}
		if _, err := json.Marshal(anthReq); err != nil {
			b.Fatalf("marshal failed: %v", err)
		}
	}
}

// BenchmarkOpenAISSEStreamDecode measures canonical OpenAI SSE stream decoding throughput (chunks/sec).
func BenchmarkOpenAISSEStreamDecode(b *testing.B) {
	const tokensPerStream = 50
	fixture := buildOpenAISSEFixture(tokensPerStream)
	ctx := context.Background()

	var totalChunks int64
	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()

	for i := 0; i < b.N; i++ {
		body := io.NopCloser(bytes.NewReader(fixture))
		sr := &openAIStreamReader{
			ctx:       ctx,
			body:      body,
			reader:    bufio.NewReaderSize(body, 16*1024),
			startTime: start,
		}
		for {
			_, err := sr.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				b.Fatalf("Recv failed: %v", err)
			}
			totalChunks++
		}
		_ = sr.Close()
	}

	elapsed := b.Elapsed()
	if elapsed > 0 {
		b.ReportMetric(float64(totalChunks)/elapsed.Seconds(), "chunks/sec")
	}
}
