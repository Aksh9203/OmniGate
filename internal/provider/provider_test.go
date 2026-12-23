package provider

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/openai"
)

func TestNewTransportEnforcesInvariants(t *testing.T) {
	tr := NewTransport(config.TransportConfig{
		MaxIdleConns:        10, // below 512 minimum; must be clamped up
		MaxIdleConnsPerHost: 8,  // below 128 minimum; must be clamped up
	})
	defer tr.CloseIdleConnections()

	if tr.MaxIdleConns < 512 {
		t.Fatalf("expected MaxIdleConns >= 512, got %d", tr.MaxIdleConns)
	}
	if tr.MaxIdleConnsPerHost < 128 {
		t.Fatalf("expected MaxIdleConnsPerHost >= 128, got %d", tr.MaxIdleConnsPerHost)
	}
	if tr.IdleConnTimeout != 90*time.Second {
		t.Fatalf("expected IdleConnTimeout 90s, got %s", tr.IdleConnTimeout)
	}
	if tr.ResponseHeaderTimeout <= 0 {
		t.Fatalf("expected explicit ResponseHeaderTimeout > 0, got %s", tr.ResponseHeaderTimeout)
	}
}

func TestOpenAICompatInjectsStreamOptionsIncludeUsage(t *testing.T) {
	var sawIncludeUsage bool

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		var body openai.ChatCompletionRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if body.StreamOptions != nil && body.StreamOptions.IncludeUsage {
			sawIncludeUsage = true
		}

		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Hi\"},\"finish_reason\":null}]}\n\n")
		flusher.Flush()
		_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"gpt-4o-mini\",\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":1,\"total_tokens\":6}}\n\n")
		flusher.Flush()
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer upstream.Close()

	tr := NewTransport(config.TransportConfig{})
	defer tr.CloseIdleConnections()
	client := NewHTTPClient(tr)

	p := NewOpenAICompat("openai-test", config.ProviderConfig{
		Type:    config.ProviderTypeOpenAI,
		BaseURL: upstream.URL,
		APIKey:  "test-key",
	}, client)

	stream, err := p.ChatCompletionStream(context.Background(), &openai.ChatCompletionRequest{
		Model:    "gpt-4o-mini",
		Messages: []openai.Message{{Role: "user", Content: openai.StringContent("hello")}},
		Stream:   true,
	})
	if err != nil {
		t.Fatalf("ChatCompletionStream failed: %v", err)
	}
	defer stream.Close()

	for {
		_, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Recv failed: %v", err)
		}
	}

	if !sawIncludeUsage {
		t.Fatal("expected OpenAICompatProvider to inject stream_options.include_usage=true")
	}
	if stream.Usage() == nil || stream.Usage().TotalTokens != 6 {
		t.Fatalf("expected captured stream usage total=6, got %+v", stream.Usage())
	}
}

func TestBedrockConverseAndStream(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		if auth := r.Header.Get("Authorization"); !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 ") {
			http.Error(w, "missing sigv4 header", http.StatusUnauthorized)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/converse") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{
				"output": {"message": {"role": "assistant", "content": [{"text": "Hello from Bedrock"}]}},
				"stopReason": "end_turn",
				"usage": {"inputTokens": 10, "outputTokens": 4, "totalTokens": 14}
			}`)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/converse-stream") {
			w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
			_, _ = w.Write(encodeTestAWSEventFrame("messageStart", `{"role":"assistant"}`))
			_, _ = w.Write(encodeTestAWSEventFrame("contentBlockDelta", `{"delta":{"text":"Bed"}}`))
			_, _ = w.Write(encodeTestAWSEventFrame("contentBlockDelta", `{"delta":{"text":"rock"}}`))
			_, _ = w.Write(encodeTestAWSEventFrame("messageStop", `{"stopReason":"end_turn"}`))
			_, _ = w.Write(encodeTestAWSEventFrame("metadata", `{"usage":{"inputTokens":9,"outputTokens":2,"totalTokens":11}}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer upstream.Close()

	tr := NewTransport(config.TransportConfig{})
	defer tr.CloseIdleConnections()
	p := NewBedrock("bedrock-test", config.ProviderConfig{
		Type:               config.ProviderTypeBedrock,
		BaseURL:            upstream.URL,
		AWSRegion:          "us-east-1",
		AWSAccessKeyID:     "AKIAIOSFODNN7EXAMPLE",
		AWSSecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}, NewHTTPClient(tr))

	req := &openai.ChatCompletionRequest{
		Model: "anthropic.claude-3-5-haiku-20241022-v1:0",
		Messages: []openai.Message{
			{Role: "system", Content: openai.StringContent("Be brief.")},
			{Role: "user", Content: openai.StringContent("Say hi")},
		},
	}

	resp, err := p.ChatCompletion(context.Background(), req)
	if err != nil {
		t.Fatalf("Bedrock ChatCompletion failed: %v", err)
	}
	if got := resp.Choices[0].Message.Content.Text(); got != "Hello from Bedrock" {
		t.Fatalf("unexpected bedrock content: %q", got)
	}
	if resp.Usage == nil || resp.Usage.TotalTokens != 14 {
		t.Fatalf("unexpected bedrock usage: %+v", resp.Usage)
	}

	stream, err := p.ChatCompletionStream(context.Background(), req)
	if err != nil {
		t.Fatalf("Bedrock ChatCompletionStream failed: %v", err)
	}
	defer stream.Close()

	var text strings.Builder
	for {
		ch, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Bedrock stream Recv failed: %v", err)
		}
		for _, c := range ch.Choices {
			if c.Delta.Content != nil {
				text.WriteString(*c.Delta.Content)
			}
		}
	}
	if text.String() != "Bedrock" {
		t.Fatalf("expected streamed bedrock text 'Bedrock', got %q", text.String())
	}
	if stream.Usage() == nil || stream.Usage().TotalTokens != 11 {
		t.Fatalf("expected bedrock stream usage total=11, got %+v", stream.Usage())
	}
}

func encodeTestAWSEventFrame(eventType, jsonPayload string) []byte {
	var hdr bytes.Buffer
	name := ":event-type"
	hdr.WriteByte(byte(len(name)))
	hdr.WriteString(name)
	hdr.WriteByte(7) // string value type
	_ = binary.Write(&hdr, binary.BigEndian, uint16(len(eventType)))
	hdr.WriteString(eventType)

	headerBytes := hdr.Bytes()
	payloadBytes := []byte(jsonPayload)
	totalLen := uint32(12 + len(headerBytes) + len(payloadBytes) + 4)

	var frame bytes.Buffer
	_ = binary.Write(&frame, binary.BigEndian, totalLen)
	_ = binary.Write(&frame, binary.BigEndian, uint32(len(headerBytes)))
	_ = binary.Write(&frame, binary.BigEndian, uint32(0)) // prelude crc (unused in test decoder)
	frame.Write(headerBytes)
	frame.Write(payloadBytes)
	_ = binary.Write(&frame, binary.BigEndian, uint32(0)) // message crc
	return frame.Bytes()
}

func TestBedrockEventStreamFrameSizeCapAndSigV4DoubleEncode(t *testing.T) {
	// 1. S12: Frame exceeding maxEventStreamFrameBytes must be rejected without allocating.
	var huge bytes.Buffer
	_ = binary.Write(&huge, binary.BigEndian, uint32(maxEventStreamFrameBytes+1))
	_ = binary.Write(&huge, binary.BigEndian, uint32(0))
	_ = binary.Write(&huge, binary.BigEndian, uint32(0))
	if _, _, err := readAWSEventStreamFrame(&huge); err == nil {
		t.Fatal("expected error for oversized AWS EventStream frame")
	}

	// 2. S13: SigV4 canonical URI must double-encode ':' (%3A -> %253A) for Bedrock model IDs.
	got := sigV4CanonicalURI("/model/anthropic.claude-3-5-haiku-20241022-v1%3A0/converse")
	want := "/model/anthropic.claude-3-5-haiku-20241022-v1%253A0/converse"
	if got != want {
		t.Fatalf("sigV4CanonicalURI mismatch:\ngot:  %s\nwant: %s", got, want)
	}
}
