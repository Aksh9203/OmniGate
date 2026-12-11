package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	pgvector "github.com/pgvector/pgvector-go"

	"github.com/Aksh9203/omnigate/internal/openai"
)

// SemanticCacheMigrationSQL creates the pgvector extension, semantic_cache table,
// tenant-scoped lookup index, and HNSW cosine similarity index.
const SemanticCacheMigrationSQL = `
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS semantic_cache (
    id BIGSERIAL PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    model_alias TEXT NOT NULL,
    system_prompt_hash TEXT NOT NULL,
    prompt_text TEXT NOT NULL,
    response_json JSONB NOT NULL,
    embedding VECTOR(384) NOT NULL,
    hit_count BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_semantic_cache_tenant_scope
    ON semantic_cache (tenant_id, model_alias, system_prompt_hash, expires_at);

CREATE INDEX IF NOT EXISTS idx_semantic_cache_embedding_hnsw
    ON semantic_cache
    USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);
`

// SemanticSearchSQL enforces strict tenant_id AND system_prompt_hash isolation on every L2 lookup.
const SemanticSearchSQL = `
SELECT id, response_json, 1 - (embedding <=> $4) AS similarity
FROM semantic_cache
WHERE tenant_id = $1
  AND model_alias = $2
  AND system_prompt_hash = $3
  AND expires_at > NOW()
ORDER BY embedding <=> $4
LIMIT 1
`

const semanticInsertSQL = `
INSERT INTO semantic_cache (
    tenant_id,
    model_alias,
    system_prompt_hash,
    prompt_text,
    response_json,
    embedding,
    expires_at
) VALUES ($1, $2, $3, $4, $5, $6, $7)
`

const semanticIncrementHitSQL = `
UPDATE semantic_cache
SET hit_count = hit_count + 1
WHERE id = $1
`

// SemanticEntry is a single tenant-isolated entry written into L2 semantic cache.
type SemanticEntry struct {
	TenantID         string
	ModelAlias       string
	SystemPromptHash string
	PromptText       string
	Response         *openai.ChatCompletionResponse
	Embedding        []float32
	ExpiresAt        time.Time
}

// SemanticHit holds a matched L2 cached response and its cosine similarity score.
type SemanticHit struct {
	ID         int64
	Response   *openai.ChatCompletionResponse
	Similarity float64
}

// SemanticStore abstracts the L2 vector cache backend (PostgreSQL pgvector HNSW or in-memory test store).
type SemanticStore interface {
	Migrate(ctx context.Context) error
	Search(ctx context.Context, tenantID, modelAlias, systemPromptHash string, embedding []float32, minSimilarity float64) (*SemanticHit, bool, error)
	Store(ctx context.Context, entry SemanticEntry) error
}

// PgVectorStore implements L2 HNSW semantic caching on PostgreSQL 16 + pgvector.
type PgVectorStore struct {
	pool *pgxpool.Pool
}

// NewPgVectorStore creates a pgvector-backed L2 semantic cache store.
func NewPgVectorStore(pool *pgxpool.Pool) *PgVectorStore {
	return &PgVectorStore{pool: pool}
}

// Migrate applies the idempotent semantic_cache DDL and HNSW index creation.
func (s *PgVectorStore) Migrate(ctx context.Context) error {
	if s == nil || s.pool == nil {
		return errors.New("pgvector store pool is nil")
	}
	if _, err := s.pool.Exec(ctx, SemanticCacheMigrationSQL); err != nil {
		return fmt.Errorf("migrate semantic_cache schema: %w", err)
	}
	return nil
}

// Search queries pgvector HNSW strictly filtered by (tenant_id, model_alias, system_prompt_hash, expires_at > NOW()).
func (s *PgVectorStore) Search(
	ctx context.Context,
	tenantID, modelAlias, systemPromptHash string,
	embedding []float32,
	minSimilarity float64,
) (*SemanticHit, bool, error) {
	if s == nil || s.pool == nil {
		return nil, false, nil
	}
	if err := validateSemanticScope(tenantID, modelAlias, systemPromptHash, embedding); err != nil {
		return nil, false, err
	}

	var (
		id           int64
		responseJSON []byte
		similarity   float64
	)
	vec := pgvector.NewVector(embedding)
	err := s.pool.QueryRow(ctx, SemanticSearchSQL, tenantID, modelAlias, systemPromptHash, vec).
		Scan(&id, &responseJSON, &similarity)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("pgvector semantic search: %w", err)
	}

	if similarity < minSimilarity {
		return nil, false, nil
	}

	var resp openai.ChatCompletionResponse
	if err := json.Unmarshal(responseJSON, &resp); err != nil {
		return nil, false, fmt.Errorf("unmarshal l2 cached response: %w", err)
	}

	// Best-effort hit_count increment without failing the cache hit.
	_, _ = s.pool.Exec(ctx, semanticIncrementHitSQL, id)

	return &SemanticHit{
		ID:         id,
		Response:   &resp,
		Similarity: similarity,
	}, true, nil
}

// Store inserts a new tenant-scoped vector entry into semantic_cache.
func (s *PgVectorStore) Store(ctx context.Context, entry SemanticEntry) error {
	if s == nil || s.pool == nil {
		return nil
	}
	if err := validateSemanticScope(entry.TenantID, entry.ModelAlias, entry.SystemPromptHash, entry.Embedding); err != nil {
		return err
	}
	if entry.Response == nil {
		return errors.New("semantic cache entry response is nil")
	}

	raw, err := json.Marshal(entry.Response)
	if err != nil {
		return fmt.Errorf("marshal l2 response_json: %w", err)
	}

	expiresAt := entry.ExpiresAt
	if expiresAt.IsZero() {
		expiresAt = time.Now().Add(1 * time.Hour)
	}

	_, err = s.pool.Exec(
		ctx,
		semanticInsertSQL,
		entry.TenantID,
		entry.ModelAlias,
		entry.SystemPromptHash,
		entry.PromptText,
		raw,
		pgvector.NewVector(entry.Embedding),
		expiresAt,
	)
	if err != nil {
		return fmt.Errorf("pgvector semantic insert: %w", err)
	}
	return nil
}

// MemorySemanticStore is a thread-safe pure-Go in-memory SemanticStore implementing the exact
// same (tenant_id, model_alias, system_prompt_hash, expires_at) isolation and cosine similarity
// semantics as PgVectorStore, enabling zero-cost unit and E2E tests without external PostgreSQL.
type MemorySemanticStore struct {
	mu      sync.RWMutex
	nextID  int64
	entries []memorySemanticRow
	nowFn   func() time.Time
}

type memorySemanticRow struct {
	id               int64
	tenantID         string
	modelAlias       string
	systemPromptHash string
	promptText       string
	responseJSON     []byte
	embedding        []float32
	hitCount         int64
	expiresAt        time.Time
}

// NewMemorySemanticStore constructs an in-memory tenant-isolated vector store for tests.
func NewMemorySemanticStore() *MemorySemanticStore {
	return &MemorySemanticStore{
		nowFn: time.Now,
	}
}

func (m *MemorySemanticStore) Migrate(_ context.Context) error { return nil }

func (m *MemorySemanticStore) Search(
	ctx context.Context,
	tenantID, modelAlias, systemPromptHash string,
	embedding []float32,
	minSimilarity float64,
) (*SemanticHit, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if err := validateSemanticScope(tenantID, modelAlias, systemPromptHash, embedding); err != nil {
		return nil, false, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.nowFn()
	bestIdx := -1
	bestSim := -2.0

	for i := range m.entries {
		row := &m.entries[i]
		if row.tenantID != tenantID || row.modelAlias != modelAlias || row.systemPromptHash != systemPromptHash {
			continue
		}
		if !row.expiresAt.After(now) {
			continue
		}
		sim := CosineSimilarity(row.embedding, embedding)
		if sim > bestSim {
			bestSim = sim
			bestIdx = i
		}
	}

	if bestIdx == -1 || bestSim < minSimilarity {
		return nil, false, nil
	}

	row := &m.entries[bestIdx]
	row.hitCount++

	var resp openai.ChatCompletionResponse
	if err := json.Unmarshal(row.responseJSON, &resp); err != nil {
		return nil, false, fmt.Errorf("unmarshal memory l2 cached response: %w", err)
	}

	return &SemanticHit{
		ID:         row.id,
		Response:   &resp,
		Similarity: bestSim,
	}, true, nil
}

func (m *MemorySemanticStore) Store(ctx context.Context, entry SemanticEntry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateSemanticScope(entry.TenantID, entry.ModelAlias, entry.SystemPromptHash, entry.Embedding); err != nil {
		return err
	}
	if entry.Response == nil {
		return errors.New("semantic cache entry response is nil")
	}
	raw, err := json.Marshal(entry.Response)
	if err != nil {
		return fmt.Errorf("marshal l2 response_json: %w", err)
	}
	expiresAt := entry.ExpiresAt
	if expiresAt.IsZero() {
		expiresAt = m.nowFn().Add(1 * time.Hour)
	}

	vecCopy := append([]float32(nil), entry.Embedding...)

	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextID++
	m.entries = append(m.entries, memorySemanticRow{
		id:               m.nextID,
		tenantID:         entry.TenantID,
		modelAlias:       entry.ModelAlias,
		systemPromptHash: entry.SystemPromptHash,
		promptText:       entry.PromptText,
		responseJSON:     raw,
		embedding:        vecCopy,
		expiresAt:        expiresAt,
	})
	return nil
}

// Len returns the number of entries stored (useful for tests).
func (m *MemorySemanticStore) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.entries)
}

func validateSemanticScope(tenantID, modelAlias, systemPromptHash string, embedding []float32) error {
	if strings.TrimSpace(tenantID) == "" {
		return errors.New("semantic cache requires non-empty tenant_id")
	}
	if strings.TrimSpace(modelAlias) == "" {
		return errors.New("semantic cache requires non-empty model_alias")
	}
	if strings.TrimSpace(systemPromptHash) == "" {
		return errors.New("semantic cache requires non-empty system_prompt_hash")
	}
	if len(embedding) == 0 {
		return errors.New("semantic cache requires non-empty embedding vector")
	}
	return nil
}
