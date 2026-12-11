package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Aksh9203/omnigate/internal/openai"
)

const defaultL1Prefix = "cache:l1"

// ExactCache defines the L1 exact-match response cache contract.
type ExactCache interface {
	Get(ctx context.Context, tenantID, modelAlias, systemPromptHash, messagesHash string) (*openai.ChatCompletionResponse, bool, error)
	Set(ctx context.Context, tenantID, modelAlias, systemPromptHash, messagesHash string, resp *openai.ChatCompletionResponse, ttl time.Duration) error
}

// RedisExactCache implements L1 sub-millisecond SHA-256 exact response caching in Redis 7.
type RedisExactCache struct {
	client redis.UniversalClient
	prefix string
}

// NewRedisExactCache creates an L1 Redis exact cache.
func NewRedisExactCache(client redis.UniversalClient, prefix string) *RedisExactCache {
	if strings.TrimSpace(prefix) == "" {
		prefix = defaultL1Prefix
	}
	return &RedisExactCache{
		client: client,
		prefix: prefix,
	}
}

// BuildL1Key enforces strict multi-tenant AND system_prompt_hash isolation in every Redis key.
func BuildL1Key(prefix, tenantID, modelAlias, systemPromptHash, messagesHash string) (string, error) {
	if strings.TrimSpace(tenantID) == "" {
		return "", errors.New("l1 cache key requires non-empty tenant_id")
	}
	if strings.TrimSpace(modelAlias) == "" {
		return "", errors.New("l1 cache key requires non-empty model_alias")
	}
	if strings.TrimSpace(systemPromptHash) == "" {
		return "", errors.New("l1 cache key requires non-empty system_prompt_hash")
	}
	if strings.TrimSpace(messagesHash) == "" {
		return "", errors.New("l1 cache key requires non-empty messages_hash")
	}
	if strings.TrimSpace(prefix) == "" {
		prefix = defaultL1Prefix
	}
	return fmt.Sprintf("%s:{%s}:%s:%s:%s", prefix, tenantID, modelAlias, systemPromptHash, messagesHash), nil
}

// Get retrieves a cached response from Redis L1, scoped strictly to tenant_id and system_prompt_hash.
func (c *RedisExactCache) Get(ctx context.Context, tenantID, modelAlias, systemPromptHash, messagesHash string) (*openai.ChatCompletionResponse, bool, error) {
	if c == nil || c.client == nil {
		return nil, false, nil
	}
	key, err := BuildL1Key(c.prefix, tenantID, modelAlias, systemPromptHash, messagesHash)
	if err != nil {
		return nil, false, err
	}

	raw, err := c.client.Get(ctx, key).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("redis l1 get: %w", err)
	}

	var resp openai.ChatCompletionResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, false, fmt.Errorf("unmarshal l1 cached response: %w", err)
	}
	return &resp, true, nil
}

// Set stores a JSON-serialized completion response in Redis L1 with TTL.
func (c *RedisExactCache) Set(ctx context.Context, tenantID, modelAlias, systemPromptHash, messagesHash string, resp *openai.ChatCompletionResponse, ttl time.Duration) error {
	if c == nil || c.client == nil || resp == nil {
		return nil
	}
	key, err := BuildL1Key(c.prefix, tenantID, modelAlias, systemPromptHash, messagesHash)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		return fmt.Errorf("marshal l1 cached response: %w", err)
	}
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	if err := c.client.Set(ctx, key, raw, ttl).Err(); err != nil {
		return fmt.Errorf("redis l1 set: %w", err)
	}
	return nil
}
