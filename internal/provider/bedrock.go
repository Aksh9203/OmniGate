package provider

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/openai"
)

// BedrockProvider implements Provider for the AWS Bedrock Converse API
// (/model/{modelId}/converse and /model/{modelId}/converse-stream).
type BedrockProvider struct {
	name    string
	cfg     config.ProviderConfig
	client  *http.Client
	baseURL string
	region  string
}

// NewBedrock creates a clean pure-Go AWS Bedrock Converse provider adapter.
func NewBedrock(name string, cfg config.ProviderConfig, client *http.Client) *BedrockProvider {
	region := cfg.AWSRegion
	if region == "" {
		region = "us-east-1"
	}
	baseURL := strings.TrimRight(cfg.BaseURL, "/")
	if baseURL == "" {
		baseURL = fmt.Sprintf("https://bedrock-runtime.%s.amazonaws.com", region)
	}
	return &BedrockProvider{
		name:    name,
		cfg:     cfg,
		client:  client,
		baseURL: baseURL,
		region:  region,
	}
}

func (p *BedrockProvider) Name() string              { return p.name }
func (p *BedrockProvider) Type() config.ProviderType { return config.ProviderTypeBedrock }

type bedrockConverseRequest struct {
	System          []bedrockTextBlock      `json:"system,omitempty"`
	Messages        []bedrockMessage        `json:"messages"`
	InferenceConfig *bedrockInferenceConfig `json:"inferenceConfig,omitempty"`
}

type bedrockMessage struct {
	Role    string             `json:"role"`
	Content []bedrockTextBlock `json:"content"`
}

type bedrockTextBlock struct {
	Text string `json:"text"`
}

type bedrockInferenceConfig struct {
	MaxTokens     *int     `json:"maxTokens,omitempty"`
	Temperature   *float64 `json:"temperature,omitempty"`
	TopP          *float64 `json:"topP,omitempty"`
	StopSequences []string `json:"stopSequences,omitempty"`
}

type bedrockConverseResponse struct {
	Output struct {
		Message struct {
			Role    string             `json:"role"`
			Content []bedrockTextBlock `json:"content"`
		} `json:"message"`
	} `json:"output"`
	StopReason string `json:"stopReason"`
	Usage      struct {
		InputTokens  int `json:"inputTokens"`
		OutputTokens int `json:"outputTokens"`
		TotalTokens  int `json:"totalTokens"`
	} `json:"usage"`
}

func translateOpenAIToBedrockRequest(req *openai.ChatCompletionRequest) *bedrockConverseRequest {
	var system []bedrockTextBlock
	messages := make([]bedrockMessage, 0, len(req.Messages))

	for _, m := range req.Messages {
		text := m.Content.Text()
		switch m.Role {
		case "system", "developer":
			if text != "" {
				system = append(system, bedrockTextBlock{Text: text})
			}
		case "assistant":
			messages = append(messages, bedrockMessage{
				Role:    "assistant",
				Content: []bedrockTextBlock{{Text: text}},
			})
		default:
			messages = append(messages, bedrockMessage{
				Role:    "user",
				Content: []bedrockTextBlock{{Text: text}},
			})
		}
	}

	var inf *bedrockInferenceConfig
	maxTok, hasMax := req.EffectiveMaxTokens()
	if hasMax || req.Temperature != nil || req.TopP != nil || len(req.Stop) > 0 {
		inf = &bedrockInferenceConfig{
			Temperature:   req.Temperature,
			TopP:          req.TopP,
			StopSequences: []string(req.Stop),
		}
		if hasMax {
			inf.MaxTokens = &maxTok
		}
	}

	return &bedrockConverseRequest{
		System:          system,
		Messages:        messages,
		InferenceConfig: inf,
	}
}

func mapBedrockStopReason(reason string) string {
	switch reason {
	case "end_turn", "stop_sequence":
		return "stop"
	case "max_tokens":
		return "length"
	case "tool_use":
		return "tool_calls"
	case "content_filtered", "guardrail_intervened":
		return "content_filter"
	default:
		return "stop"
	}
}

// ChatCompletion executes a non-streaming AWS Bedrock Converse request.
func (p *BedrockProvider) ChatCompletion(ctx context.Context, req *openai.ChatCompletionRequest) (*openai.ChatCompletionResponse, error) {
	payload := translateOpenAIToBedrockRequest(req)
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal bedrock request: %w", err)
	}

	endpoint := fmt.Sprintf("%s/model/%s/converse", p.baseURL, url.PathEscape(req.Model))
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("build bedrock http request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	p.signRequest(httpReq, bodyBytes, time.Now().UTC())

	resp, err := p.client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("provider %s request failed: %w", p.name, err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxDrainBytes))
		return nil, parseUpstreamError(p.name, resp.StatusCode, resp.Header, errBody)
	}

	var bResp bedrockConverseResponse
	if err := json.NewDecoder(resp.Body).Decode(&bResp); err != nil {
		return nil, fmt.Errorf("provider %s decode response: %w", p.name, err)
	}

	var sb strings.Builder
	for _, blk := range bResp.Output.Message.Content {
		sb.WriteString(blk.Text)
	}
	total := bResp.Usage.TotalTokens
	if total == 0 {
		total = bResp.Usage.InputTokens + bResp.Usage.OutputTokens
	}

	return &openai.ChatCompletionResponse{
		ID:      fmt.Sprintf("chatcmpl-bedrock-%d", time.Now().UnixNano()),
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   req.Model,
		Choices: []openai.Choice{
			{
				Index: 0,
				Message: openai.Message{
					Role:    "assistant",
					Content: openai.StringContent(sb.String()),
				},
				FinishReason: openai.StringPtr(mapBedrockStopReason(bResp.StopReason)),
			},
		},
		Usage: &openai.Usage{
			PromptTokens:     bResp.Usage.InputTokens,
			CompletionTokens: bResp.Usage.OutputTokens,
			TotalTokens:      total,
		},
	}, nil
}

// ChatCompletionStream executes a streaming AWS Bedrock ConverseStream request and decodes
// AWS EventStream frames into canonical OpenAI ChatCompletionChunks.
func (p *BedrockProvider) ChatCompletionStream(ctx context.Context, req *openai.ChatCompletionRequest) (StreamReader, error) {
	payload := translateOpenAIToBedrockRequest(req)
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal bedrock stream request: %w", err)
	}

	endpoint := fmt.Sprintf("%s/model/%s/converse-stream", p.baseURL, url.PathEscape(req.Model))
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("build bedrock stream http request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/vnd.amazon.eventstream")
	p.signRequest(httpReq, bodyBytes, time.Now().UTC())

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

	return &bedrockStreamReader{
		ctx:       ctx,
		body:      resp.Body,
		model:     req.Model,
		id:        fmt.Sprintf("chatcmpl-bedrock-%d", time.Now().UnixNano()),
		created:   time.Now().Unix(),
		startTime: startTime,
	}, nil
}

type bedrockStreamReader struct {
	ctx       context.Context
	body      io.ReadCloser
	model     string
	id        string
	created   int64
	startTime time.Time

	mu        sync.Mutex
	ttft      time.Duration
	ttftSet   bool
	usage     *openai.Usage
	closeOnce sync.Once
}

// Recv decodes the next AWS EventStream binary frame into an OpenAI ChatCompletionChunk.
func (s *bedrockStreamReader) Recv() (*openai.ChatCompletionChunk, error) {
	for {
		if err := s.ctx.Err(); err != nil {
			_ = s.Close()
			return nil, err
		}

		headers, payload, err := readAWSEventStreamFrame(s.body)
		if err != nil {
			_ = s.Close()
			if errors.Is(err, io.EOF) {
				return nil, io.EOF
			}
			if ctxErr := s.ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, fmt.Errorf("read bedrock event stream: %w", err)
		}

		eventType := headers[":event-type"]
		switch eventType {
		case "messageStart":
			empty := ""
			return &openai.ChatCompletionChunk{
				ID:      s.id,
				Object:  "chat.completion.chunk",
				Created: s.created,
				Model:   s.model,
				Choices: []openai.ChunkChoice{
					{
						Index: 0,
						Delta: openai.Delta{
							Role:    "assistant",
							Content: &empty,
						},
					},
				},
			}, nil

		case "contentBlockDelta":
			var ev struct {
				Delta struct {
					Text string `json:"text"`
				} `json:"delta"`
			}
			if err := json.Unmarshal(payload, &ev); err != nil {
				_ = s.Close()
				return nil, fmt.Errorf("decode bedrock contentBlockDelta: %w", err)
			}
			if ev.Delta.Text == "" {
				continue
			}
			s.mu.Lock()
			if !s.ttftSet {
				s.ttft = time.Since(s.startTime)
				s.ttftSet = true
			}
			s.mu.Unlock()
			txt := ev.Delta.Text
			return &openai.ChatCompletionChunk{
				ID:      s.id,
				Object:  "chat.completion.chunk",
				Created: s.created,
				Model:   s.model,
				Choices: []openai.ChunkChoice{
					{
						Index: 0,
						Delta: openai.Delta{Content: &txt},
					},
				},
			}, nil

		case "messageStop":
			var ev struct {
				StopReason string `json:"stopReason"`
			}
			_ = json.Unmarshal(payload, &ev)
			return &openai.ChatCompletionChunk{
				ID:      s.id,
				Object:  "chat.completion.chunk",
				Created: s.created,
				Model:   s.model,
				Choices: []openai.ChunkChoice{
					{
						Index:        0,
						Delta:        openai.Delta{},
						FinishReason: openai.StringPtr(mapBedrockStopReason(ev.StopReason)),
					},
				},
			}, nil

		case "metadata":
			var ev struct {
				Usage struct {
					InputTokens  int `json:"inputTokens"`
					OutputTokens int `json:"outputTokens"`
					TotalTokens  int `json:"totalTokens"`
				} `json:"usage"`
			}
			if err := json.Unmarshal(payload, &ev); err == nil {
				total := ev.Usage.TotalTokens
				if total == 0 {
					total = ev.Usage.InputTokens + ev.Usage.OutputTokens
				}
				u := &openai.Usage{
					PromptTokens:     ev.Usage.InputTokens,
					CompletionTokens: ev.Usage.OutputTokens,
					TotalTokens:      total,
				}
				s.mu.Lock()
				uCopy := *u
				s.usage = &uCopy
				s.mu.Unlock()
				return &openai.ChatCompletionChunk{
					ID:      s.id,
					Object:  "chat.completion.chunk",
					Created: s.created,
					Model:   s.model,
					Choices: []openai.ChunkChoice{},
					Usage:   u,
				}, nil
			}
		}
	}
}

func (s *bedrockStreamReader) Usage() *openai.Usage {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.usage == nil {
		return nil
	}
	u := *s.usage
	return &u
}

func (s *bedrockStreamReader) TTFT() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ttft
}

func (s *bedrockStreamReader) Close() error {
	var closeErr error
	s.closeOnce.Do(func() {
		if s.body != nil {
			closeErr = s.body.Close()
		}
	})
	return closeErr
}

// maxEventStreamFrameBytes caps AWS EventStream frame allocations (matching AWS's 16 MiB limit).
const maxEventStreamFrameBytes = 16 << 20

// readAWSEventStreamFrame decodes a single AWS EventStream binary message:
// [total_length:4][headers_length:4][prelude_crc:4][headers:headers_length][payload:...][message_crc:4].
func readAWSEventStreamFrame(r io.Reader) (map[string]string, []byte, error) {
	var prelude [12]byte
	if _, err := io.ReadFull(r, prelude[:]); err != nil {
		return nil, nil, err
	}
	totalLen := binary.BigEndian.Uint32(prelude[0:4])
	headersLen := binary.BigEndian.Uint32(prelude[4:8])
	if totalLen < 16 || totalLen > maxEventStreamFrameBytes || headersLen > totalLen-16 {
		return nil, nil, fmt.Errorf("invalid aws eventstream frame lengths: total=%d headers=%d", totalLen, headersLen)
	}

	remaining := make([]byte, totalLen-12)
	if _, err := io.ReadFull(r, remaining); err != nil {
		return nil, nil, err
	}

	headerBytes := remaining[:headersLen]
	payload := remaining[headersLen : len(remaining)-4]

	headers := make(map[string]string)
	pos := 0
	for pos < len(headerBytes) {
		nameLen := int(headerBytes[pos])
		pos++
		if pos+nameLen >= len(headerBytes) {
			break
		}
		name := string(headerBytes[pos : pos+nameLen])
		pos += nameLen

		valType := headerBytes[pos]
		pos++
		switch valType {
		case 7: // UTF-8 string
			if pos+2 > len(headerBytes) {
				pos = len(headerBytes)
				break
			}
			vLen := int(binary.BigEndian.Uint16(headerBytes[pos : pos+2]))
			pos += 2
			if pos+vLen > len(headerBytes) {
				pos = len(headerBytes)
				break
			}
			headers[name] = string(headerBytes[pos : pos+vLen])
			pos += vLen
		case 0, 1: // bool true/false (0 bytes)
		case 2: // byte
			pos++
		case 3: // short
			pos += 2
		case 4: // int
			pos += 4
		case 5, 8: // long / timestamp
			pos += 8
		case 6: // bytes
			if pos+2 > len(headerBytes) {
				pos = len(headerBytes)
				break
			}
			vLen := int(binary.BigEndian.Uint16(headerBytes[pos : pos+2]))
			pos += 2 + vLen
		case 9: // uuid
			pos += 16
		default:
			pos = len(headerBytes)
		}
	}

	return headers, payload, nil
}

// signRequest applies pure-Go AWS SigV4 headers when AWS credentials are configured,
// or falls back to Bearer token auth when using a custom/mock Bedrock endpoint.
func (p *BedrockProvider) signRequest(req *http.Request, body []byte, now time.Time) {
	if p.cfg.AWSAccessKeyID == "" || p.cfg.AWSSecretAccessKey == "" {
		if p.cfg.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+p.cfg.APIKey)
		}
		return
	}

	const service = "bedrock"
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	payloadHash := sha256Hex(body)

	req.Header.Set("Host", req.URL.Host)
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if p.cfg.AWSSessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", p.cfg.AWSSessionToken)
	}

	headerKeys := []string{"host", "x-amz-content-sha256", "x-amz-date"}
	if p.cfg.AWSSessionToken != "" {
		headerKeys = append(headerKeys, "x-amz-security-token")
	}
	sort.Strings(headerKeys)

	var canonicalHeaders strings.Builder
	for _, k := range headerKeys {
		val := strings.TrimSpace(req.Header.Get(k))
		if k == "host" && val == "" {
			val = req.URL.Host
		}
		canonicalHeaders.WriteString(k)
		canonicalHeaders.WriteByte(':')
		canonicalHeaders.WriteString(val)
		canonicalHeaders.WriteByte('\n')
	}
	signedHeaders := strings.Join(headerKeys, ";")

	canonicalURI := sigV4CanonicalURI(req.URL.EscapedPath())
	canonicalReq := strings.Join([]string{
		req.Method,
		canonicalURI,
		req.URL.RawQuery,
		canonicalHeaders.String(),
		signedHeaders,
		payloadHash,
	}, "\n")

	credentialScope := fmt.Sprintf("%s/%s/%s/aws4_request", dateStamp, p.region, service)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		credentialScope,
		sha256Hex([]byte(canonicalReq)),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+p.cfg.AWSSecretAccessKey), dateStamp)
	kRegion := hmacSHA256(kDate, p.region)
	kService := hmacSHA256(kRegion, service)
	kSigning := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	authHeader := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		p.cfg.AWSAccessKeyID, credentialScope, signedHeaders, signature)
	req.Header.Set("Authorization", authHeader)
}

// sigV4CanonicalURI double-encodes URI path segments per AWS SigV4 rules for non-S3 services
// (e.g., bedrock model IDs containing ':' encoded as '%3A' become '%253A' in the canonical request).
func sigV4CanonicalURI(escapedPath string) string {
	if escapedPath == "" {
		return "/"
	}
	const hexUpper = "0123456789ABCDEF"
	var sb strings.Builder
	sb.Grow(len(escapedPath) + 8)
	for i := 0; i < len(escapedPath); i++ {
		c := escapedPath[i]
		if c == '/' || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~' {
			sb.WriteByte(c)
		} else {
			sb.WriteByte('%')
			sb.WriteByte(hexUpper[c>>4])
			sb.WriteByte(hexUpper[c&0x0F])
		}
	}
	return sb.String()
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(data))
	return mac.Sum(nil)
}
