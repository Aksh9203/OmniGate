package cache

import (
	"bufio"
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/openai"
	"github.com/Aksh9203/omnigate/internal/provider"
)

func newTestCacheManager(t *testing.T) (*Manager, *miniredis.Miniredis, *MemorySemanticStore) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	l1 := NewRedisExactCache(rdb, "cache:l1")
	l2 := NewMemorySemanticStore()
	emb := NewMockEmbedder(DefaultEmbeddingDimensions)

	l1On, l2On := true, true
	maxTemp := 0.2
	mgr := NewManager(config.CacheConfig{
		Enabled:             true,
		L1Enabled:           &l1On,
		L1TTL:               15 * time.Minute,
		L1KeyPrefix:         "cache:l1",
		L2Enabled:           &l2On,
		L2TTL:               1 * time.Hour,
		SimilarityThreshold: 0.95,
		MaxTemperature:      &maxTemp,
		WriteWorkers:        2,
		WriteQueueSize:      64,
		Embedder: config.EmbedderConfig{
			Type:       "mock",
			Dimensions: 384,
			Timeout:    2 * time.Second,
		},
	}, l1, l2, emb)
	t.Cleanup(mgr.Close)

	return mgr, mr, l2
}

func makeResponse(id, text string) *openai.ChatCompletionResponse {
	return &openai.ChatCompletionResponse{
		ID:      id,
		Object:  "chat.completion",
		Created: 1700000000,
		Model:   "gpt-4o-mini",
		Choices: []openai.Choice{
			{
				Index: 0,
				Message: openai.Message{
					Role:    "assistant",
					Content: openai.StringContent(text),
				},
				FinishReason: openai.StringPtr("stop"),
			},
		},
		Usage: &openai.Usage{
			PromptTokens:     12,
			CompletionTokens: 8,
			TotalTokens:      20,
		},
	}
}

func TestMockEmbedderParaphraseAndOrthogonality(t *testing.T) {
	emb := NewMockEmbedder(384)
	ctx := context.Background()

	v1, err := emb.Embed(ctx, "How do I reset my account password?")
	if err != nil {
		t.Fatalf("Embed v1 failed: %v", err)
	}
	v2, err := emb.Embed(ctx, "Please tell me how to reset my account password")
	if err != nil {
		t.Fatalf("Embed v2 failed: %v", err)
	}
	v3, err := emb.Embed(ctx, "What is the weather forecast in Tokyo tomorrow?")
	if err != nil {
		t.Fatalf("Embed v3 failed: %v", err)
	}

	if len(v1) != 384 || len(v2) != 384 {
		t.Fatalf("expected 384-dim vectors, got %d and %d", len(v1), len(v2))
	}

	// Verify L2 normalization.
	var normSq float64
	for _, x := range v1 {
		normSq += float64(x) * float64(x)
	}
	if math.Abs(math.Sqrt(normSq)-1.0) > 1e-4 {
		t.Fatalf("expected L2 norm 1.0, got %.6f", math.Sqrt(normSq))
	}

	simSame := CosineSimilarity(v1, v1)
	if simSame < 0.9999 {
		t.Fatalf("expected identical prompt similarity ~1.0, got %.6f", simSame)
	}

	simPara := CosineSimilarity(v1, v2)
	if simPara < 0.95 {
		t.Fatalf("expected paraphrase similarity >= 0.95, got %.4f", simPara)
	}

	simUnrelated := CosineSimilarity(v1, v3)
	if simUnrelated >= 0.50 {
		t.Fatalf("expected unrelated prompt similarity < 0.50, got %.4f", simUnrelated)
	}
}

func TestHTTPEmbedder(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		if r.URL.Path != "/v1/embeddings" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer emb-secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"embedding":[3.0, 4.0]}]}`))
	}))
	defer srv.Close()

	tr := provider.NewTransport(config.TransportConfig{})
	defer tr.CloseIdleConnections()
	client := provider.NewHTTPClient(tr)

	emb := NewHTTPEmbedder(srv.URL, "emb-secret", "text-embedding-3-small", 2, client)
	vec, err := emb.Embed(context.Background(), "hello world")
	if err != nil {
		t.Fatalf("HTTPEmbedder.Embed failed: %v", err)
	}
	if len(vec) != 2 || math.Abs(float64(vec[0])-0.6) > 1e-4 || math.Abs(float64(vec[1])-0.8) > 1e-4 {
		t.Fatalf("expected normalized [0.6, 0.8], got %v", vec)
	}
}

func TestTwoTierL1ExactAndL2SemanticHit(t *testing.T) {
	mgr, _, _ := newTestCacheManager(t)
	ctx := context.Background()

	reqExact := &openai.ChatCompletionRequest{
		Model: "smart-fast",
		Messages: []openai.Message{
			{Role: "system", Content: openai.StringContent("You are support.")},
			{Role: "user", Content: openai.StringContent("How do I reset my account password?")},
		},
	}

	// 1. Cold lookup -> MISS.
	res1 := mgr.Lookup(ctx, "tenant-a", reqExact, nil)
	if res1.Status != StatusMiss {
		t.Fatalf("expected initial MISS, got %s", res1.Status)
	}

	// Store response asynchronously and wait for workers to flush.
	mgr.StoreAsync(res1.Key, makeResponse("chatcmpl-1", "Visit settings -> security -> reset password."))
	if !mgr.WaitIdle(2 * time.Second) {
		t.Fatal("timed out waiting for async cache write")
	}

	// 2. Identical request -> HIT-L1.
	res2 := mgr.Lookup(ctx, "tenant-a", reqExact, nil)
	if res2.Status != StatusHitL1 {
		t.Fatalf("expected HIT-L1 for identical request, got %s", res2.Status)
	}
	if res2.Response == nil || res2.Response.Choices[0].Message.Content.Text() != "Visit settings -> security -> reset password." {
		t.Fatalf("unexpected L1 cached response: %+v", res2.Response)
	}

	// 3. Paraphrased request -> MISS in L1, HIT-L2 via cosine similarity >= 0.95!
	reqPara := &openai.ChatCompletionRequest{
		Model: "smart-fast",
		Messages: []openai.Message{
			{Role: "system", Content: openai.StringContent("You are support.")},
			{Role: "user", Content: openai.StringContent("Please tell me how to reset my account password")},
		},
	}
	res3 := mgr.Lookup(ctx, "tenant-a", reqPara, nil)
	if res3.Status != StatusHitL2 {
		t.Fatalf("expected HIT-L2 for paraphrased request, got %s (sim=%.4f)", res3.Status, res3.Similarity)
	}
	if res3.Similarity < 0.95 {
		t.Fatalf("expected L2 similarity >= 0.95, got %.4f", res3.Similarity)
	}
	if res3.Response.Choices[0].Message.Content.Text() != "Visit settings -> security -> reset password." {
		t.Fatalf("unexpected L2 cached response: %+v", res3.Response)
	}
}

func TestMultiTenantAndSystemPromptIsolation(t *testing.T) {
	mgr, _, _ := newTestCacheManager(t)
	ctx := context.Background()

	req := &openai.ChatCompletionRequest{
		Model: "smart-fast",
		Messages: []openai.Message{
			{Role: "system", Content: openai.StringContent("You are Tenant A private assistant.")},
			{Role: "user", Content: openai.StringContent("What is our internal release code?")},
		},
	}

	// Tenant A caches a secret answer.
	missA := mgr.Lookup(ctx, "tenant-a", req, nil)
	if missA.Status != StatusMiss {
		t.Fatalf("expected MISS for tenant-a, got %s", missA.Status)
	}
	mgr.StoreAsync(missA.Key, makeResponse("secret-a", "SECRET-ALPHA-9999"))
	if !mgr.WaitIdle(2 * time.Second) {
		t.Fatal("timed out waiting for async write")
	}

	// Verify Tenant A hits L1.
	hitA := mgr.Lookup(ctx, "tenant-a", req, nil)
	if hitA.Status != StatusHitL1 {
		t.Fatalf("expected HIT-L1 for tenant-a, got %s", hitA.Status)
	}

	// CRITICAL SECURITY TEST: Tenant B sends the EXACT SAME prompt & system prompt -> MUST BE MISS!
	resB := mgr.Lookup(ctx, "tenant-b", req, nil)
	if resB.Status != StatusMiss {
		t.Fatalf("TENANT LEAK! tenant-b received %s instead of MISS", resB.Status)
	}
	if resB.Response != nil {
		t.Fatalf("TENANT LEAK! tenant-b received response: %+v", resB.Response)
	}

	// SYSTEM PROMPT ISOLATION: Tenant A with a DIFFERENT system prompt -> MUST BE MISS in both L1 and L2!
	reqDiffSys := &openai.ChatCompletionRequest{
		Model: "smart-fast",
		Messages: []openai.Message{
			{Role: "system", Content: openai.StringContent("You are a public marketing bot.")},
			{Role: "user", Content: openai.StringContent("What is our internal release code?")},
		},
	}
	resDiffSys := mgr.Lookup(ctx, "tenant-a", reqDiffSys, nil)
	if resDiffSys.Status != StatusMiss {
		t.Fatalf("SYSTEM PROMPT LEAK! different system prompt received %s instead of MISS", resDiffSys.Status)
	}
}

func TestCacheEligibilityGuards(t *testing.T) {
	mgr, _, l2 := newTestCacheManager(t)
	ctx := context.Background()

	// Seed a cached response at default temperature.
	reqBase := &openai.ChatCompletionRequest{
		Model:    "smart-fast",
		Messages: []openai.Message{{Role: "user", Content: openai.StringContent("Explain Go channels.")}},
	}
	miss := mgr.Lookup(ctx, "tenant-a", reqBase, nil)
	mgr.StoreAsync(miss.Key, makeResponse("c1", "Go channels synchronize goroutines."))
	mgr.WaitIdle(2 * time.Second)

	// 1. temperature: 0.9 (> 0.2) must bypass cache cleanly.
	highTemp := 0.9
	reqHighTemp := reqBase.Clone()
	reqHighTemp.Temperature = &highTemp
	resTemp := mgr.Lookup(ctx, "tenant-a", reqHighTemp, nil)
	if resTemp.Status != StatusBypass {
		t.Fatalf("expected BYPASS for temperature=0.9, got %s", resTemp.Status)
	}

	// 2. X-Cache-Control: no-cache must bypass cache cleanly.
	hdrs := http.Header{}
	hdrs.Set("X-Cache-Control", "no-cache")
	resNoCache := mgr.Lookup(ctx, "tenant-a", reqBase, hdrs)
	if resNoCache.Status != StatusBypass {
		t.Fatalf("expected BYPASS for X-Cache-Control: no-cache, got %s", resNoCache.Status)
	}

	// 3. Responses containing tool_calls must NOT be cached.
	toolResp := &openai.ChatCompletionResponse{
		ID:    "tool-1",
		Model: "gpt-4o-mini",
		Choices: []openai.Choice{
			{
				Index: 0,
				Message: openai.Message{
					Role:      "assistant",
					ToolCalls: json.RawMessage(`[{"id":"call_1","type":"function"}]`),
				},
				FinishReason: openai.StringPtr("tool_calls"),
			},
		},
	}
	if IsResponseEligible(toolResp) {
		t.Fatal("expected tool_calls response to be ineligible for caching")
	}
	beforeLen := l2.Len()
	mgr.StoreAsync(miss.Key, toolResp)
	mgr.WaitIdle(2 * time.Second)
	if l2.Len() != beforeLen {
		t.Fatalf("tool_calls response must not be written to L2 cache")
	}
}

func TestPgVectorMigrationAndSearchSQLInvariants(t *testing.T) {
	mustContainMigration := []string{
		"CREATE EXTENSION IF NOT EXISTS vector",
		"CREATE TABLE IF NOT EXISTS semantic_cache",
		"tenant_id TEXT NOT NULL",
		"system_prompt_hash TEXT NOT NULL",
		"embedding VECTOR(384) NOT NULL",
		"USING hnsw (embedding vector_cosine_ops)",
		"WITH (m = 16, ef_construction = 64)",
	}
	for _, sub := range mustContainMigration {
		if !strings.Contains(SemanticCacheMigrationSQL, sub) {
			t.Fatalf("SemanticCacheMigrationSQL missing %q", sub)
		}
	}

	mustContainSearch := []string{
		"WHERE tenant_id = $1",
		"AND model_alias = $2",
		"AND system_prompt_hash = $3",
		"AND expires_at > NOW()",
		"ORDER BY embedding <=> $4",
		"LIMIT 1",
	}
	for _, sub := range mustContainSearch {
		if !strings.Contains(SemanticSearchSQL, sub) {
			t.Fatalf("SemanticSearchSQL missing tenant/isolation clause %q", sub)
		}
	}
}

func TestSSEReplayProducesSpecValidStream(t *testing.T) {
	rec := httptest.NewRecorder()
	resp := makeResponse("chatcmpl-cached-1", "Hello from semantic cache!")

	WriteSSEReplay(context.Background(), rec, rec, LookupResult{
		Status:     StatusHitL2,
		Response:   resp,
		Similarity: 0.9742,
	}, "tenant-acme")

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rec.Code)
	}
	if got := rec.Header().Get("X-OmniGate-Cache"); got != StatusHitL2 {
		t.Fatalf("expected X-OmniGate-Cache=HIT-L2, got %q", got)
	}
	if got := rec.Header().Get("X-OmniGate-Cache-Similarity"); got != "0.9742" {
		t.Fatalf("expected X-OmniGate-Cache-Similarity=0.9742, got %q", got)
	}

	var (
		text       strings.Builder
		sawRole    bool
		sawFinish  bool
		sawUsage   bool
		sawDone    bool
	)
	scanner := bufio.NewScanner(rec.Body)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if payload == "[DONE]" {
			sawDone = true
			break
		}
		var ch openai.ChatCompletionChunk
		if err := json.Unmarshal([]byte(payload), &ch); err != nil {
			t.Fatalf("invalid SSE chunk JSON %q: %v", payload, err)
		}
		for _, c := range ch.Choices {
			if c.Delta.Role == "assistant" {
				sawRole = true
			}
			if c.Delta.Content != nil {
				text.WriteString(*c.Delta.Content)
			}
			if c.FinishReason != nil && *c.FinishReason == "stop" {
				sawFinish = true
			}
		}
		if ch.Usage != nil && ch.Usage.TotalTokens == 20 {
			sawUsage = true
		}
	}

	if !sawRole || !sawFinish || !sawUsage || !sawDone {
		t.Fatalf("incomplete SSE replay: role=%v finish=%v usage=%v done=%v", sawRole, sawFinish, sawUsage, sawDone)
	}
	if text.String() != "Hello from semantic cache!" {
		t.Fatalf("unexpected replayed text: %q", text.String())
	}
}

func TestCacheEligibilityAndCanonicalizationEdgeCases(t *testing.T) {
	// 1. Multimodal image_url, tools, response_format, n > 1, and ToolCalls must bypass cache.
	n2 := 2
	nonCacheable := []*openai.ChatCompletionRequest{
		{
			Model:    "smart-fast",
			N:        &n2,
			Messages: []openai.Message{{Role: "user", Content: openai.StringContent("hi")}},
		},
		{
			Model:    "smart-fast",
			Messages: []openai.Message{{Role: "user", Content: openai.StringContent("hi")}},
			Extra:    map[string]json.RawMessage{"tools": json.RawMessage(`[{"type":"function"}]`)},
		},
		{
			Model:    "smart-fast",
			Messages: []openai.Message{{Role: "user", Content: openai.StringContent("hi")}},
			Extra:    map[string]json.RawMessage{"response_format": json.RawMessage(`{"type":"json_object"}`)},
		},
		{
			Model: "smart-fast",
			Messages: []openai.Message{{
				Role:    "user",
				Content: openai.MessageContent{Raw: json.RawMessage(`[{"type":"text","text":"Describe"},{"type":"image_url","image_url":{"url":"https://example.com/a.png"}}]`)},
			}},
		},
		{
			Model: "smart-fast",
			Messages: []openai.Message{{
				Role:      "assistant",
				Content:   openai.StringContent(""),
				ToolCalls: json.RawMessage(`[{"id":"call_1","type":"function"}]`),
			}},
		},
	}
	for i, req := range nonCacheable {
		if eligible, _ := IsRequestEligible(req, nil, 0.2); eligible {
			t.Fatalf("case %d: expected cache bypass (eligible=false), got eligible=true", i)
		}
	}

	// 2. Different max_tokens and stop sequences must produce distinct messagesHash values.
	max10, max100 := 10, 100
	reqA := &openai.ChatCompletionRequest{
		Model:     "smart-fast",
		MaxTokens: &max10,
		Messages:  []openai.Message{{Role: "user", Content: openai.StringContent("Count")}},
	}
	reqB := &openai.ChatCompletionRequest{
		Model:     "smart-fast",
		MaxTokens: &max100,
		Messages:  []openai.Message{{Role: "user", Content: openai.StringContent("Count")}},
	}
	reqC := &openai.ChatCompletionRequest{
		Model:     "smart-fast",
		MaxTokens: &max10,
		Stop:      openai.StopSequences{"\n"},
		Messages:  []openai.Message{{Role: "user", Content: openai.StringContent("Count")}},
	}
	_, hA, _ := CanonicalizeRequest(reqA)
	_, hB, _ := CanonicalizeRequest(reqB)
	_, hC, _ := CanonicalizeRequest(reqC)
	if hA == hB || hA == hC {
		t.Fatalf("expected distinct hashes for different max_tokens/stop: hA=%s hB=%s hC=%s", hA, hB, hC)
	}
}
