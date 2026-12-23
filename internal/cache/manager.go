package cache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/openai"
)

// Status values emitted in the X-OmniGate-Cache response header.
const (
	StatusHitL1  = "HIT-L1"
	StatusHitL2  = "HIT-L2"
	StatusMiss   = "MISS"
	StatusBypass = "BYPASS"
)

// PreparedKey holds canonicalized tenant-isolated lookup metadata computed once per request
// and reused during async cache write-back.
type PreparedKey struct {
	TenantID         string
	ModelAlias       string
	SystemPromptHash string
	MessagesHash     string
	PromptText       string
	Eligible         bool
	UseSemantic      bool
	Embedding        []float32
}

// LookupResult describes the outcome of a two-tier cache lookup.
type LookupResult struct {
	Status     string // HIT-L1, HIT-L2, MISS, BYPASS
	Response   *openai.ChatCompletionResponse
	Similarity float64
	Key        PreparedKey
}

type writeJob struct {
	key        PreparedKey
	resp       *openai.ChatCompletionResponse
	l1Only     bool
}

// Manager orchestrates Tenant-Isolated L1 (Redis Exact) + L2 (pgvector HNSW Semantic) caching
// with bounded asynchronous write-back workers.
type Manager struct {
	cfg      config.CacheConfig
	exact    ExactCache
	semantic SemanticStore
	embedder Embedder

	writeMu   sync.RWMutex
	closed    bool
	writeCh   chan writeJob
	wg        sync.WaitGroup
	closeOnce sync.Once

	l1Hits        atomic.Int64
	l2Hits        atomic.Int64
	misses        atomic.Int64
	bypasses      atomic.Int64
	droppedWrites atomic.Int64
	pendingWrites atomic.Int64
}

// NewManager constructs a Two-Tier cache Manager and launches its async write-back workers.
func NewManager(cfg config.CacheConfig, exact ExactCache, semantic SemanticStore, embedder Embedder) *Manager {
	if cfg.L1TTL <= 0 {
		cfg.L1TTL = 15 * time.Minute
	}
	if cfg.L2TTL <= 0 {
		cfg.L2TTL = 1 * time.Hour
	}
	if cfg.SimilarityThreshold <= 0 {
		cfg.SimilarityThreshold = 0.95
	}
	if cfg.WriteWorkers < 1 {
		cfg.WriteWorkers = 4
	}
	if cfg.WriteQueueSize < 1 {
		cfg.WriteQueueSize = 256
	}

	m := &Manager{
		cfg:      cfg,
		exact:    exact,
		semantic: semantic,
		embedder: embedder,
		writeCh:  make(chan writeJob, cfg.WriteQueueSize),
	}

	for i := 0; i < cfg.WriteWorkers; i++ {
		m.wg.Add(1)
		go m.writeWorker()
	}
	return m
}

// Close gracefully drains all queued async cache write-back jobs and stops worker goroutines.
func (m *Manager) Close() {
	if m == nil {
		return
	}
	m.closeOnce.Do(func() {
		m.writeMu.Lock()
		m.closed = true
		close(m.writeCh)
		m.writeMu.Unlock()
		m.wg.Wait()
	})
}

// WaitIdle waits up to timeout for all queued async cache writes to complete (useful in tests).
func (m *Manager) WaitIdle(timeout time.Duration) bool {
	if m == nil {
		return true
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if m.pendingWrites.Load() == 0 {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return m.pendingWrites.Load() == 0
}

// Stats returns atomic hit/miss counters for telemetry and tests.
func (m *Manager) Stats() (l1Hits, l2Hits, misses, bypasses, dropped int64) {
	return m.l1Hits.Load(), m.l2Hits.Load(), m.misses.Load(), m.bypasses.Load(), m.droppedWrites.Load()
}

// CanonicalizeRequest computes deterministic, tenant-independent hashes and prompt text:
//   - systemPromptHash: SHA-256 of concatenated system/developer messages
//   - messagesHash: SHA-256 of canonicalized (role, content) message sequence
//   - promptText: concatenated non-system messages for L2 semantic embedding
func CanonicalizeRequest(req *openai.ChatCompletionRequest) (systemPromptHash, messagesHash, promptText string) {
	var sysParts []string
	var promptParts []string

	type canonMsg struct {
		Role       string          `json:"role"`
		Content    string          `json:"content"`
		Name       string          `json:"name,omitempty"`
		ToolCallID string          `json:"tool_call_id,omitempty"`
		ToolCalls  json.RawMessage `json:"tool_calls,omitempty"`
	}
	type canonPayload struct {
		Messages  []canonMsg           `json:"messages"`
		MaxTokens int                  `json:"max_tokens,omitempty"`
		Stop      openai.StopSequences `json:"stop,omitempty"`
	}
	canon := make([]canonMsg, 0, len(req.Messages))

	for _, m := range req.Messages {
		text := strings.TrimSpace(m.Content.Text())
		canon = append(canon, canonMsg{
			Role:       m.Role,
			Content:    text,
			Name:       m.Name,
			ToolCallID: m.ToolCallID,
			ToolCalls:  m.ToolCalls,
		})
		switch m.Role {
		case "system", "developer":
			if text != "" {
				sysParts = append(sysParts, text)
			}
		default:
			if text != "" {
				promptParts = append(promptParts, text)
			}
		}
	}

	sysJoined := strings.Join(sysParts, "\n\n")
	sysSum := sha256.Sum256([]byte(sysJoined))
	systemPromptHash = hex.EncodeToString(sysSum[:])

	maxTok, _ := req.EffectiveMaxTokens()
	canonBytes, _ := json.Marshal(canonPayload{
		Messages:  canon,
		MaxTokens: maxTok,
		Stop:      req.Stop,
	})
	msgSum := sha256.Sum256(canonBytes)
	messagesHash = hex.EncodeToString(msgSum[:])

	promptText = strings.Join(promptParts, "\n")
	return systemPromptHash, messagesHash, promptText
}

// IsRequestEligible enforces the cache eligibility guard for incoming requests.
func IsRequestEligible(req *openai.ChatCompletionRequest, headers http.Header, maxTemp float64) (eligible bool, useSemantic bool) {
	if req == nil || len(req.Messages) == 0 {
		return false, false
	}
	if req.Temperature != nil && *req.Temperature > maxTemp {
		return false, false
	}
	if req.N != nil && *req.N > 1 {
		return false, false
	}
	if hasNonCacheableRequestFields(req) {
		return false, false
	}
	if hasNoCacheHeader(headers) {
		return false, false
	}

	mode := strings.ToLower(strings.TrimSpace(headers.Get("X-Cache-Mode")))
	switch mode {
	case "off", "none", "bypass":
		return false, false
	case "exact":
		return true, false
	case "semantic", "":
		return true, true
	default:
		return true, true
	}
}

func hasNonCacheableRequestFields(req *openai.ChatCompletionRequest) bool {
	for _, key := range []string{"tools", "functions", "tool_choice", "function_call", "response_format"} {
		if raw, ok := req.Extra[key]; ok {
			trimmed := bytes.TrimSpace(raw)
			if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
				return true
			}
		}
	}
	for _, m := range req.Messages {
		if m.ToolCallID != "" {
			return true
		}
		if trimmed := bytes.TrimSpace(m.ToolCalls); len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) && !bytes.Equal(trimmed, []byte("[]")) {
			return true
		}
		if hasNonTextContentPart(m.Content.Raw) {
			return true
		}
	}
	return false
}

func hasNonTextContentPart(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return false
	}
	var parts []struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(trimmed, &parts); err != nil {
		return true
	}
	for _, p := range parts {
		if p.Type != "" && p.Type != "text" {
			return true
		}
	}
	return false
}

func hasNoCacheHeader(headers http.Header) bool {
	if headers == nil {
		return false
	}
	for _, name := range []string{"X-Cache-Control", "Cache-Control"} {
		for _, v := range headers.Values(name) {
			lower := strings.ToLower(v)
			if strings.Contains(lower, "no-cache") || strings.Contains(lower, "no-store") {
				return true
			}
		}
	}
	return false
}

// IsResponseEligible ensures responses with tool calls, errors, or empty content are never cached.
func IsResponseEligible(resp *openai.ChatCompletionResponse) bool {
	if resp == nil || len(resp.Choices) == 0 {
		return false
	}
	hasText := false
	for _, ch := range resp.Choices {
		if len(ch.Message.ToolCalls) > 0 {
			return false
		}
		if ch.FinishReason != nil {
			switch *ch.FinishReason {
			case "tool_calls", "function_call", "content_filter":
				return false
			}
		}
		if strings.TrimSpace(ch.Message.Content.Text()) != "" {
			hasText = true
		}
	}
	return hasText
}

// Lookup checks L1 (Redis exact) first, then L2 (pgvector HNSW semantic) strictly scoped to
// (tenant_id, model_alias, system_prompt_hash).
func (m *Manager) Lookup(ctx context.Context, tenantID string, req *openai.ChatCompletionRequest, headers http.Header) LookupResult {
	if m == nil {
		return LookupResult{Status: StatusBypass}
	}

	eligible, useSemantic := IsRequestEligible(req, headers, m.cfg.EffectiveMaxTemperature())
	if !eligible || strings.TrimSpace(tenantID) == "" || strings.TrimSpace(req.Model) == "" {
		m.bypasses.Add(1)
		return LookupResult{Status: StatusBypass}
	}

	sysHash, msgHash, promptText := CanonicalizeRequest(req)
	key := PreparedKey{
		TenantID:         tenantID,
		ModelAlias:       req.Model,
		SystemPromptHash: sysHash,
		MessagesHash:     msgHash,
		PromptText:       promptText,
		Eligible:         true,
		UseSemantic:      useSemantic,
	}

	// Tier 1: Sub-millisecond Redis exact hash lookup.
	if m.cfg.IsL1Enabled() && m.exact != nil {
		resp, hit, err := m.exact.Get(ctx, key.TenantID, key.ModelAlias, key.SystemPromptHash, key.MessagesHash)
		if err != nil {
			log.Printf("WARN: l1 cache get failed (continuing): %v", err)
		} else if hit && resp != nil {
			m.l1Hits.Add(1)
			return LookupResult{
				Status:     StatusHitL1,
				Response:   resp,
				Similarity: 1.0,
				Key:        key,
			}
		}
	}

	// Tier 2: Tenant-isolated pgvector HNSW semantic lookup.
	if useSemantic && m.cfg.IsL2Enabled() && m.semantic != nil && m.embedder != nil && promptText != "" {
		embedCtx := ctx
		var cancel context.CancelFunc
		if m.cfg.Embedder.Timeout > 0 {
			embedCtx, cancel = context.WithTimeout(ctx, m.cfg.Embedder.Timeout)
		}
		vec, err := m.embedder.Embed(embedCtx, promptText)
		if cancel != nil {
			cancel()
		}
		if err != nil {
			log.Printf("WARN: l2 embedder failed (continuing): %v", err)
		} else {
			key.Embedding = vec
			hit, ok, err := m.semantic.Search(
				ctx,
				key.TenantID,
				key.ModelAlias,
				key.SystemPromptHash,
				vec,
				m.cfg.SimilarityThreshold,
			)
			if err != nil {
				log.Printf("WARN: l2 semantic cache search failed (continuing): %v", err)
			} else if ok && hit != nil && hit.Response != nil {
				m.l2Hits.Add(1)
				// Asynchronously promote L2 hit into L1 exact cache for this exact phrasing.
				m.enqueueWrite(writeJob{key: key, resp: hit.Response, l1Only: true})
				return LookupResult{
					Status:     StatusHitL2,
					Response:   hit.Response,
					Similarity: hit.Similarity,
					Key:        key,
				}
			}
		}
	}

	m.misses.Add(1)
	return LookupResult{
		Status: StatusMiss,
		Key:    key,
	}
}

// StoreAsync enqueues a non-blocking write-back into L1 and L2 caches after a successful upstream completion.
func (m *Manager) StoreAsync(key PreparedKey, resp *openai.ChatCompletionResponse) {
	if m == nil || !key.Eligible || !IsResponseEligible(resp) {
		return
	}
	// Deep-clone via JSON so subsequent caller mutation cannot race with async workers.
	cloned := cloneResponse(resp)
	if cloned == nil {
		return
	}
	m.enqueueWrite(writeJob{
		key:  key,
		resp: cloned,
	})
}

func (m *Manager) enqueueWrite(job writeJob) {
	m.writeMu.RLock()
	defer m.writeMu.RUnlock()
	if m.closed {
		return
	}
	m.pendingWrites.Add(1)
	select {
	case m.writeCh <- job:
	default:
		m.pendingWrites.Add(-1)
		m.droppedWrites.Add(1)
	}
}

func (m *Manager) writeWorker() {
	defer m.wg.Done()
	for job := range m.writeCh {
		m.executeWrite(job)
		m.pendingWrites.Add(-1)
	}
}

func (m *Manager) executeWrite(job writeJob) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if m.cfg.IsL1Enabled() && m.exact != nil {
		if err := m.exact.Set(
			ctx,
			job.key.TenantID,
			job.key.ModelAlias,
			job.key.SystemPromptHash,
			job.key.MessagesHash,
			job.resp,
			m.cfg.L1TTL,
		); err != nil {
			log.Printf("WARN: async l1 cache write failed: %v", err)
		}
	}

	if job.l1Only || !job.key.UseSemantic || !m.cfg.IsL2Enabled() || m.semantic == nil || m.embedder == nil || job.key.PromptText == "" {
		return
	}

	vec := job.key.Embedding
	if len(vec) == 0 {
		var err error
		vec, err = m.embedder.Embed(ctx, job.key.PromptText)
		if err != nil {
			log.Printf("WARN: async l2 embed failed: %v", err)
			return
		}
	}

	entry := SemanticEntry{
		TenantID:         job.key.TenantID,
		ModelAlias:       job.key.ModelAlias,
		SystemPromptHash: job.key.SystemPromptHash,
		PromptText:       job.key.PromptText,
		Response:         job.resp,
		Embedding:        vec,
		ExpiresAt:        time.Now().Add(m.cfg.L2TTL),
	}
	if err := m.semantic.Store(ctx, entry); err != nil {
		log.Printf("WARN: async l2 semantic cache write failed: %v", err)
	}
}

func cloneResponse(resp *openai.ChatCompletionResponse) *openai.ChatCompletionResponse {
	if resp == nil {
		return nil
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		return nil
	}
	var cp openai.ChatCompletionResponse
	if err := json.Unmarshal(raw, &cp); err != nil {
		return nil
	}
	return &cp
}

// WriteCacheHeaders sets X-OmniGate-Cache (and X-OmniGate-Cache-Similarity on L2 hits).
func WriteCacheHeaders(w http.ResponseWriter, res LookupResult) {
	if res.Status == "" {
		return
	}
	w.Header().Set("X-OmniGate-Cache", res.Status)
	if res.Status == StatusHitL2 && res.Similarity > 0 {
		w.Header().Set("X-OmniGate-Cache-Similarity", strconv.FormatFloat(res.Similarity, 'f', 4, 64))
	}
}

// ReplayChunks converts a cached ChatCompletionResponse into a spec-valid sequence of OpenAI
// ChatCompletionChunk SSE payloads (role chunk -> token chunks -> finish chunk -> usage chunk).
func ReplayChunks(resp *openai.ChatCompletionResponse) []*openai.ChatCompletionChunk {
	if resp == nil {
		return nil
	}
	id := resp.ID
	if id == "" {
		id = fmt.Sprintf("chatcmpl-cache-%d", time.Now().UnixNano())
	}
	created := resp.Created
	if created == 0 {
		created = time.Now().Unix()
	}

	var text string
	finishReason := "stop"
	if len(resp.Choices) > 0 {
		text = resp.Choices[0].Message.Content.Text()
		if resp.Choices[0].FinishReason != nil && *resp.Choices[0].FinishReason != "" {
			finishReason = *resp.Choices[0].FinishReason
		}
	}

	tokens := splitReplayTokens(text)
	chunks := make([]*openai.ChatCompletionChunk, 0, len(tokens)+3)

	// 1. Initial role chunk.
	empty := ""
	chunks = append(chunks, &openai.ChatCompletionChunk{
		ID:      id,
		Object:  "chat.completion.chunk",
		Created: created,
		Model:   resp.Model,
		Choices: []openai.ChunkChoice{
			{
				Index: 0,
				Delta: openai.Delta{
					Role:    "assistant",
					Content: &empty,
				},
			},
		},
	})

	// 2. Content delta chunks.
	for _, tok := range tokens {
		t := tok
		chunks = append(chunks, &openai.ChatCompletionChunk{
			ID:      id,
			Object:  "chat.completion.chunk",
			Created: created,
			Model:   resp.Model,
			Choices: []openai.ChunkChoice{
				{
					Index: 0,
					Delta: openai.Delta{
						Content: &t,
					},
				},
			},
		})
	}

	// 3. Finish reason chunk.
	chunks = append(chunks, &openai.ChatCompletionChunk{
		ID:      id,
		Object:  "chat.completion.chunk",
		Created: created,
		Model:   resp.Model,
		Choices: []openai.ChunkChoice{
			{
				Index:        0,
				Delta:        openai.Delta{},
				FinishReason: openai.StringPtr(finishReason),
			},
		},
	})

	// 4. Optional final usage chunk (matching stream_options.include_usage).
	if resp.Usage != nil {
		u := *resp.Usage
		chunks = append(chunks, &openai.ChatCompletionChunk{
			ID:      id,
			Object:  "chat.completion.chunk",
			Created: created,
			Model:   resp.Model,
			Choices: []openai.ChunkChoice{},
			Usage:   &u,
		})
	}

	return chunks
}

// WriteSSEReplay streams a cached response as spec-valid OpenAI SSE data frames ending in data: [DONE].
func WriteSSEReplay(
	ctx context.Context,
	w http.ResponseWriter,
	flusher http.Flusher,
	res LookupResult,
	tenantID string,
) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	WriteCacheHeaders(w, res)
	w.Header().Set("X-OmniGate-Provider", "cache")
	if res.Response != nil && res.Response.Model != "" {
		w.Header().Set("X-OmniGate-Model", res.Response.Model)
	}
	w.Header().Set("X-OmniGate-Failover-Count", "0")
	w.Header().Set("X-OmniGate-TTFT-Ms", "0")
	if tenantID != "" {
		w.Header().Set("X-OmniGate-Tenant", tenantID)
	}
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	for _, chunk := range ReplayChunks(res.Response) {
		if ctx.Err() != nil {
			return
		}
		payload, err := json.Marshal(chunk)
		if err != nil {
			return
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
			return
		}
		flusher.Flush()
	}

	if ctx.Err() == nil {
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}
}

// splitReplayTokens splits text into word-boundary chunks while preserving exact whitespace.
func splitReplayTokens(text string) []string {
	if text == "" {
		return nil
	}
	var out []string
	var cur strings.Builder
	inSpace := false
	for _, r := range text {
		isSp := unicode.IsSpace(r)
		if cur.Len() > 0 && isSp && !inSpace {
			out = append(out, cur.String())
			cur.Reset()
		}
		cur.WriteRune(r)
		inSpace = isSp
	}
	if cur.Len() > 0 {
		out = append(out, cur.String())
	}
	return out
}
