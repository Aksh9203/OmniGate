package cache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"net/http"
	"strings"
	"unicode"

	"github.com/Aksh9203/omnigate/internal/config"
)

const (
	// DefaultEmbeddingDimensions is the fixed vector dimension used by semantic_cache VECTOR(384).
	DefaultEmbeddingDimensions = 384
	maxEmbedderErrorBytes      = 1 << 20
)

// Embedder transforms canonical prompt text into a normalized embedding vector.
type Embedder interface {
	Embed(ctx context.Context, text string) ([]float32, error)
	Dimensions() int
}

// NewEmbedderFromConfig builds the configured Embedder backed by the shared tuned HTTP client.
func NewEmbedderFromConfig(cfg config.EmbedderConfig, client *http.Client) (Embedder, error) {
	dims := cfg.Dimensions
	if dims <= 0 {
		dims = DefaultEmbeddingDimensions
	}
	switch strings.ToLower(strings.TrimSpace(cfg.Type)) {
	case "", "mock":
		return NewMockEmbedder(dims), nil
	case "openai", "ollama":
		if client == nil {
			return nil, errors.New("http embedder requires a shared tuned *http.Client")
		}
		if strings.TrimSpace(cfg.BaseURL) == "" {
			return nil, errors.New("http embedder base_url must not be empty")
		}
		model := cfg.Model
		if model == "" {
			model = "text-embedding-3-small"
		}
		return NewHTTPEmbedder(cfg.BaseURL, cfg.APIKey, model, dims, client), nil
	default:
		return nil, fmt.Errorf("unsupported embedder type %q", cfg.Type)
	}
}

// HTTPEmbedder calls an OpenAI- or Ollama-compatible /v1/embeddings endpoint.
type HTTPEmbedder struct {
	baseURL string
	apiKey  string
	model   string
	dims    int
	client  *http.Client
}

// NewHTTPEmbedder creates an OpenAI/Ollama /v1/embeddings adapter using the shared tuned client.
func NewHTTPEmbedder(baseURL, apiKey, model string, dims int, client *http.Client) *HTTPEmbedder {
	if dims <= 0 {
		dims = DefaultEmbeddingDimensions
	}
	return &HTTPEmbedder{
		baseURL: strings.TrimRight(baseURL, "/"),
		apiKey:  apiKey,
		model:   model,
		dims:    dims,
		client:  client,
	}
}

func (e *HTTPEmbedder) Dimensions() int { return e.dims }

func (e *HTTPEmbedder) endpoint() string {
	if strings.HasSuffix(e.baseURL, "/v1") {
		return e.baseURL + "/embeddings"
	}
	return e.baseURL + "/v1/embeddings"
}

// Embed requests an embedding vector from /v1/embeddings and returns an L2-normalized float32 slice.
func (e *HTTPEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	payload := map[string]any{
		"model": e.model,
		"input": text,
	}
	if e.dims > 0 {
		payload["dimensions"] = e.dims
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal embeddings request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint(), bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("build embeddings request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if e.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+e.apiKey)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("embeddings request failed: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxEmbedderErrorBytes))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxEmbedderErrorBytes))
		return nil, fmt.Errorf("embeddings upstream status %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
	}

	var out struct {
		Data []struct {
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode embeddings response: %w", err)
	}
	if len(out.Data) == 0 || len(out.Data[0].Embedding) == 0 {
		return nil, errors.New("embeddings response returned empty vector")
	}

	vec := out.Data[0].Embedding
	if e.dims > 0 && len(vec) != e.dims {
		return nil, fmt.Errorf("embedding dimension mismatch: expected %d, got %d", e.dims, len(vec))
	}
	normalizeL2(vec)
	return vec, nil
}

// MockEmbedder is a deterministic, pure-Go bag-of-ngrams + content-word feature-hashing embedder
// producing L2-normalized 384-dim vectors for zero-cost local testing, CI, and pgvector HNSW benchmarks.
type MockEmbedder struct {
	dims int
}

// NewMockEmbedder creates a deterministic local embedder (defaults to 384 dimensions).
func NewMockEmbedder(dims int) *MockEmbedder {
	if dims <= 0 {
		dims = DefaultEmbeddingDimensions
	}
	return &MockEmbedder{dims: dims}
}

func (m *MockEmbedder) Dimensions() int { return m.dims }

var fillerWords = map[string]struct{}{
	"a": {}, "an": {}, "the": {}, "i": {}, "me": {}, "my": {}, "you": {}, "your": {},
	"we": {}, "our": {}, "is": {}, "are": {}, "am": {}, "was": {}, "were": {}, "be": {},
	"do": {}, "does": {}, "did": {}, "can": {}, "could": {}, "would": {}, "should": {},
	"will": {}, "may": {}, "might": {}, "to": {}, "of": {}, "in": {}, "on": {}, "for": {},
	"with": {}, "about": {}, "at": {}, "by": {}, "from": {}, "as": {}, "it": {}, "this": {},
	"that": {}, "these": {}, "those": {}, "please": {}, "tell": {}, "explain": {}, "give": {},
	"help": {}, "want": {}, "need": {}, "how": {}, "what": {}, "when": {}, "where": {}, "who": {},
	"which": {}, "why": {}, "just": {}, "really": {}, "very": {}, "so": {}, "and": {}, "or": {},
	"but": {}, "if": {}, "then": {}, "user": {}, "assistant": {},
}

// Embed hashes normalized content words, bigrams, and character n-grams into a signed
// L2-normalized vector so paraphrases yield high cosine similarity (>= 0.95) while
// unrelated prompts remain near orthogonal.
func (m *MockEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	vec := make([]float32, m.dims)
	tokens := tokenize(text)
	if len(tokens) == 0 {
		vec[0] = 1.0
		return vec, nil
	}

	contentTokens := make([]string, 0, len(tokens))
	for _, tok := range tokens {
		if _, isFiller := fillerWords[tok]; isFiller {
			addSignedFeature(vec, "f:"+tok, 0.05)
			continue
		}
		stem := lightStem(tok)
		contentTokens = append(contentTokens, stem)
		addSignedFeature(vec, "w:"+stem, 4.0)

		// Character 3-grams and 4-grams capture morphological similarity across paraphrases.
		if len(stem) >= 3 {
			for i := 0; i <= len(stem)-3; i++ {
				addSignedFeature(vec, "c3:"+stem[i:i+3], 1.5)
			}
		}
		if len(stem) >= 4 {
			for i := 0; i <= len(stem)-4; i++ {
				addSignedFeature(vec, "c4:"+stem[i:i+4], 1.0)
			}
		}
	}

	// Content-word bigrams preserve phrase order without penalizing filler-word paraphrases.
	for i := 0; i+1 < len(contentTokens); i++ {
		addSignedFeature(vec, "bg:"+contentTokens[i]+"_"+contentTokens[i+1], 1.25)
	}

	if len(contentTokens) == 0 {
		// Text contained only filler words; re-weight raw tokens so vector is still distinctive.
		for _, tok := range tokens {
			addSignedFeature(vec, "raw:"+tok, 2.0)
		}
	}

	normalizeL2(vec)
	return vec, nil
}

func tokenize(text string) []string {
	var out []string
	var cur strings.Builder
	flush := func() {
		if cur.Len() > 0 {
			out = append(out, cur.String())
			cur.Reset()
		}
	}
	for _, r := range strings.ToLower(text) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			cur.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()
	return out
}

func lightStem(w string) string {
	if len(w) <= 4 {
		return w
	}
	for _, suffix := range []string{"ing", "ers", "ies", "ed", "es", "s"} {
		if strings.HasSuffix(w, suffix) && len(w)-len(suffix) >= 3 {
			return w[:len(w)-len(suffix)]
		}
	}
	return w
}

func addSignedFeature(vec []float32, feature string, weight float32) {
	h := fnv.New64a()
	_, _ = h.Write([]byte(feature))
	sum := h.Sum64()

	idx := int(sum % uint64(len(vec)))
	sign := float32(1.0)
	if (sum>>63)&1 == 1 {
		sign = -1.0
	}
	vec[idx] += sign * weight
}

func normalizeL2(vec []float32) {
	var normSq float64
	for _, v := range vec {
		normSq += float64(v) * float64(v)
	}
	if normSq == 0 {
		if len(vec) > 0 {
			vec[0] = 1.0
		}
		return
	}
	inv := float32(1.0 / math.Sqrt(normSq))
	for i := range vec {
		vec[i] *= inv
	}
}

// CosineSimilarity computes cosine similarity in [-1, 1] between two vectors of equal length.
func CosineSimilarity(a, b []float32) float64 {
	if len(a) == 0 || len(a) != len(b) {
		return 0
	}
	var dot, normA, normB float64
	for i := range a {
		fa, fb := float64(a[i]), float64(b[i])
		dot += fa * fb
		normA += fa * fa
		normB += fb * fb
	}
	if normA == 0 || normB == 0 {
		return 0
	}
	return dot / (math.Sqrt(normA) * math.Sqrt(normB))
}
