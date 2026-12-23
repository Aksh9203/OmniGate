package config

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// ProviderType identifies the wire protocol spoken by an upstream provider.
type ProviderType string

const (
	ProviderTypeOpenAI    ProviderType = "openai"
	ProviderTypeOllama    ProviderType = "ollama"
	ProviderTypeAnthropic ProviderType = "anthropic"
	ProviderTypeBedrock   ProviderType = "bedrock"
)

// Config is the top-level OmniGate configuration loaded from YAML.
type Config struct {
	Server         ServerConfig              `yaml:"server"`
	Security       SecurityConfig            `yaml:"security"`
	Transport      TransportConfig           `yaml:"transport"`
	CircuitBreaker CircuitBreakerConfig      `yaml:"circuit_breaker"`
	Redis          RedisConfig               `yaml:"redis"`
	Postgres       PostgresConfig            `yaml:"postgres"`
	RateLimit      RateLimitConfig           `yaml:"rate_limit"`
	Cache          CacheConfig               `yaml:"cache"`
	Guardrails     GuardrailsConfig          `yaml:"guardrails"`
	Providers      map[string]ProviderConfig `yaml:"providers"`
	Models         map[string]ModelRoute     `yaml:"models"`
	Tenants        []TenantConfig            `yaml:"tenants"`
}

// SecurityConfig controls gateway administrative authentication and hardening.
type SecurityConfig struct {
	AdminAPIKey string `yaml:"admin_api_key"`
}

// GuardrailsConfig configures runtime input/output safety, DLP, prompt injection, and budget guards.
type GuardrailsConfig struct {
	Enabled                bool                   `yaml:"enabled"`
	PII                    PIIGuardrailConfig     `yaml:"pii"`
	PromptInjection        InjectionGuardConfig   `yaml:"prompt_injection"`
	Denylist               DenylistGuardConfig    `yaml:"denylist"`
	Budget                 BudgetGuardConfig      `yaml:"budget"`
	OutputStreamWindow     int                    `yaml:"output_stream_window_chars"`
	MaxMessages            int                    `yaml:"max_messages"`
	MaxPromptChars         int                    `yaml:"max_prompt_chars"`
	MaxOutputTokens        int                    `yaml:"max_output_tokens"`
}

// PIIGuardrailConfig configures PII and secret DLP detection and redaction.
type PIIGuardrailConfig struct {
	Enabled      *bool  `yaml:"enabled"`
	Action       string `yaml:"action"`        // "redact" | "block" | "audit"
	SecretAction string `yaml:"secret_action"` // "block" | "redact" | "audit"
	ScanOutput   *bool  `yaml:"scan_output"`
}

func (p PIIGuardrailConfig) IsEnabled() bool {
	return p.Enabled == nil || *p.Enabled
}

func (p PIIGuardrailConfig) ShouldScanOutput() bool {
	return p.ScanOutput == nil || *p.ScanOutput
}

// InjectionGuardConfig configures deterministic prompt-injection and Unicode smuggling detection.
type InjectionGuardConfig struct {
	Enabled   *bool   `yaml:"enabled"`
	Action    string  `yaml:"action"` // "block" | "audit"
	Threshold float64 `yaml:"threshold"`
}

func (i InjectionGuardConfig) IsEnabled() bool {
	return i.Enabled == nil || *i.Enabled
}

// DenylistGuardConfig configures custom regex/topic blocking or redaction on inputs and outputs.
type DenylistGuardConfig struct {
	Action   string   `yaml:"action"` // "block" | "redact" | "audit"
	Patterns []string `yaml:"patterns"`
}

// BudgetGuardConfig configures Redis-backed per-tenant daily USD spend caps.
type BudgetGuardConfig struct {
	Enabled              bool    `yaml:"enabled"`
	KeyPrefix            string  `yaml:"key_prefix"`
	SoftAlertRatio       float64 `yaml:"soft_alert_ratio"`
	FailOpenOnRedisError *bool   `yaml:"fail_open_on_redis_error"`
}

func (b BudgetGuardConfig) FailOpen() bool {
	if b.FailOpenOnRedisError == nil {
		return true
	}
	return *b.FailOpenOnRedisError
}

// PostgresConfig configures the PostgreSQL 16 + pgvector connection pool.
type PostgresConfig struct {
	DSN             string        `yaml:"dsn"`
	MaxConns        int32         `yaml:"max_conns"`
	MinConns        int32         `yaml:"min_conns"`
	MaxConnLifetime time.Duration `yaml:"max_conn_lifetime"`
	ConnectTimeout  time.Duration `yaml:"connect_timeout"`
}

// EmbedderConfig configures the vector embedder used for L2 semantic caching.
type EmbedderConfig struct {
	Type       string        `yaml:"type"` // "mock" | "openai" | "ollama"
	BaseURL    string        `yaml:"base_url"`
	APIKey     string        `yaml:"api_key"`
	Model      string        `yaml:"model"`
	Dimensions int           `yaml:"dimensions"`
	Timeout    time.Duration `yaml:"timeout"`
}

// CacheConfig configures the tenant-isolated L1 (Redis exact) + L2 (pgvector HNSW) cache.
type CacheConfig struct {
	Enabled             bool           `yaml:"enabled"`
	L1Enabled           *bool          `yaml:"l1_enabled"`
	L1TTL               time.Duration  `yaml:"l1_ttl"`
	L1KeyPrefix         string         `yaml:"l1_key_prefix"`
	L2Enabled           *bool          `yaml:"l2_enabled"`
	L2TTL               time.Duration  `yaml:"l2_ttl"`
	SimilarityThreshold float64        `yaml:"similarity_threshold"`
	MaxTemperature      *float64       `yaml:"max_temperature"`
	WriteWorkers        int            `yaml:"write_workers"`
	WriteQueueSize      int            `yaml:"write_queue_size"`
	Embedder            EmbedderConfig `yaml:"embedder"`
}

// IsL1Enabled reports whether Redis L1 exact caching is enabled (default true when cache is enabled).
func (c CacheConfig) IsL1Enabled() bool {
	if c.L1Enabled == nil {
		return true
	}
	return *c.L1Enabled
}

// IsL2Enabled reports whether pgvector L2 semantic caching is enabled (default true when cache is enabled).
func (c CacheConfig) IsL2Enabled() bool {
	if c.L2Enabled == nil {
		return true
	}
	return *c.L2Enabled
}

// EffectiveMaxTemperature returns the max temperature eligible for caching (default 0.2).
func (c CacheConfig) EffectiveMaxTemperature() float64 {
	if c.MaxTemperature == nil {
		return 0.2
	}
	return *c.MaxTemperature
}

// RedisConfig configures the Redis 7 connection used for atomic Lua rate limiting and L1 cache.
type RedisConfig struct {
	Addr         string        `yaml:"addr"`
	Password     string        `yaml:"password"`
	DB           int           `yaml:"db"`
	DialTimeout  time.Duration `yaml:"dial_timeout"`
	ReadTimeout  time.Duration `yaml:"read_timeout"`
	WriteTimeout time.Duration `yaml:"write_timeout"`
	PoolSize     int           `yaml:"pool_size"`
}

// RateLimitConfig configures the distributed atomic RPM + TPM rate limiter.
type RateLimitConfig struct {
	Enabled                 bool          `yaml:"enabled"`
	FailOpenOnRedisError    *bool         `yaml:"fail_open_on_redis_error"`
	DefaultMaxTokensReserve int           `yaml:"default_max_tokens_reserve"`
	KeyPrefix               string        `yaml:"key_prefix"`
	KeyTTL                  time.Duration `yaml:"key_ttl"`
}

// FailOpen reports whether Redis errors fail open (default true).
func (r RateLimitConfig) FailOpen() bool {
	if r.FailOpenOnRedisError == nil {
		return true
	}
	return *r.FailOpenOnRedisError
}

// CircuitBreakerConfig configures the sliding-window TTFT-aware circuit breaker per provider.
type CircuitBreakerConfig struct {
	Window         time.Duration `yaml:"window"`
	BucketDuration time.Duration `yaml:"bucket_duration"`
	MinSamples     int           `yaml:"min_samples"`
	MaxErrorRate   float64       `yaml:"max_error_rate"`
	TTFTSLO        time.Duration `yaml:"ttft_slo"`
	MaxSlowRate    float64       `yaml:"max_slow_rate"`
	OpenCooldown   time.Duration `yaml:"open_cooldown"`
	ProbeRequests  int           `yaml:"probe_requests"`
}

// ServerConfig configures the inbound HTTP listener.
type ServerConfig struct {
	Addr              string        `yaml:"addr"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	ReadTimeout       time.Duration `yaml:"read_timeout"`
	WriteTimeout      time.Duration `yaml:"write_timeout"`
	IdleTimeout       time.Duration `yaml:"idle_timeout"`
	ShutdownTimeout   time.Duration `yaml:"shutdown_timeout"`
}

// TransportConfig configures the shared upstream *http.Transport.
// Enforces AGENTS.md invariants: MaxIdleConns >= 512, MaxIdleConnsPerHost >= 128,
// IdleConnTimeout > 0 (default 90s), and explicit ResponseHeaderTimeout.
type TransportConfig struct {
	MaxIdleConns          int           `yaml:"max_idle_conns"`
	MaxIdleConnsPerHost   int           `yaml:"max_idle_conns_per_host"`
	MaxConnsPerHost       int           `yaml:"max_conns_per_host"`
	IdleConnTimeout       time.Duration `yaml:"idle_conn_timeout"`
	ResponseHeaderTimeout time.Duration `yaml:"response_header_timeout"`
	DialTimeout           time.Duration `yaml:"dial_timeout"`
	TLSHandshakeTimeout   time.Duration `yaml:"tls_handshake_timeout"`
}

// ProviderConfig defines a single upstream LLM provider instance.
type ProviderConfig struct {
	Type               ProviderType  `yaml:"type"`
	BaseURL            string        `yaml:"base_url"`
	APIKey             string        `yaml:"api_key"`
	AnthropicVersion   string        `yaml:"anthropic_version"`
	AWSRegion          string        `yaml:"aws_region"`
	AWSAccessKeyID     string        `yaml:"aws_access_key_id"`
	AWSSecretAccessKey string        `yaml:"aws_secret_access_key"`
	AWSSessionToken    string        `yaml:"aws_session_token"`
	Timeout            time.Duration `yaml:"timeout"`
}

// ModelRoute maps a virtual model alias to an ordered list of upstream targets.
type ModelRoute struct {
	Targets []RouteTarget `yaml:"targets"`
}

// RouteTarget specifies one concrete provider and model in a virtual alias chain.
type RouteTarget struct {
	Provider    string        `yaml:"provider"`
	Model       string        `yaml:"model"`
	Priority    int           `yaml:"priority"`
	TTFTTimeout time.Duration `yaml:"ttft_timeout"`
}

// TenantConfig defines an API tenant and its rate-limit, RBAC, and FinOps budget policy.
type TenantConfig struct {
	ID              string   `yaml:"id"`
	Name            string   `yaml:"name"`
	APIKey          string   `yaml:"api_key"`
	Tier            string   `yaml:"tier"`
	RPMLimit        int      `yaml:"rpm_limit"`
	TPMLimit        int      `yaml:"tpm_limit"`
	DailyBudgetUSD  float64  `yaml:"daily_budget_usd"`
	MaxOutputTokens int      `yaml:"max_output_tokens"`
	AllowedModels   []string `yaml:"allowed_models"`
}

var envVarPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)

// ExpandEnv interpolates ${VAR} and ${VAR:-default} expressions using lookup.
func ExpandEnv(raw string, lookup func(string) (string, bool)) string {
	return envVarPattern.ReplaceAllStringFunc(raw, func(match string) string {
		parts := envVarPattern.FindStringSubmatch(match)
		if len(parts) < 2 {
			return match
		}
		key := parts[1]
		hasDefault := strings.Contains(match, ":-")
		defaultVal := ""
		if len(parts) >= 3 {
			defaultVal = parts[2]
		}
		if val, ok := lookup(key); ok && val != "" {
			return val
		}
		if hasDefault {
			return defaultVal
		}
		return ""
	})
}

// Load reads, interpolates environment variables, applies defaults, and strictly validates a YAML config file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}
	return Parse(data, os.LookupEnv)
}

// Parse unmarshals YAML config bytes with environment variable interpolation and validation.
func Parse(data []byte, lookup func(string) (string, bool)) (*Config, error) {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	expanded := ExpandEnv(string(data), lookup)

	dec := yaml.NewDecoder(bytes.NewReader([]byte(expanded)))
	dec.KnownFields(true)

	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse yaml config: %w", err)
	}

	cfg.applyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) applyDefaults() {
	if c.Server.Addr == "" {
		c.Server.Addr = ":8080"
	}
	if c.Server.ReadHeaderTimeout == 0 {
		c.Server.ReadHeaderTimeout = 10 * time.Second
	}
	if c.Server.ReadTimeout == 0 {
		c.Server.ReadTimeout = 60 * time.Second
	}
	if c.Server.IdleTimeout == 0 {
		c.Server.IdleTimeout = 120 * time.Second
	}
	if c.Server.ShutdownTimeout == 0 {
		c.Server.ShutdownTimeout = 15 * time.Second
	}

	if c.Transport.MaxIdleConns == 0 {
		c.Transport.MaxIdleConns = 512
	}
	if c.Transport.MaxIdleConnsPerHost == 0 {
		c.Transport.MaxIdleConnsPerHost = 128
	}
	if c.Transport.IdleConnTimeout == 0 {
		c.Transport.IdleConnTimeout = 90 * time.Second
	}
	if c.Transport.ResponseHeaderTimeout == 0 {
		c.Transport.ResponseHeaderTimeout = 30 * time.Second
	}
	if c.Transport.DialTimeout == 0 {
		c.Transport.DialTimeout = 5 * time.Second
	}
	if c.Transport.TLSHandshakeTimeout == 0 {
		c.Transport.TLSHandshakeTimeout = 10 * time.Second
	}

	if c.CircuitBreaker.Window == 0 {
		c.CircuitBreaker.Window = 30 * time.Second
	}
	if c.CircuitBreaker.BucketDuration == 0 {
		c.CircuitBreaker.BucketDuration = 1 * time.Second
	}
	if c.CircuitBreaker.MinSamples == 0 {
		c.CircuitBreaker.MinSamples = 5
	}
	if c.CircuitBreaker.MaxErrorRate == 0 {
		c.CircuitBreaker.MaxErrorRate = 0.30
	}
	if c.CircuitBreaker.TTFTSLO == 0 {
		c.CircuitBreaker.TTFTSLO = 1500 * time.Millisecond
	}
	if c.CircuitBreaker.MaxSlowRate == 0 {
		c.CircuitBreaker.MaxSlowRate = 0.50
	}
	if c.CircuitBreaker.OpenCooldown == 0 {
		c.CircuitBreaker.OpenCooldown = 15 * time.Second
	}
	if c.CircuitBreaker.ProbeRequests == 0 {
		c.CircuitBreaker.ProbeRequests = 3
	}

	if c.Redis.DialTimeout == 0 {
		c.Redis.DialTimeout = 2 * time.Second
	}
	if c.Redis.ReadTimeout == 0 {
		c.Redis.ReadTimeout = 1 * time.Second
	}
	if c.Redis.WriteTimeout == 0 {
		c.Redis.WriteTimeout = 1 * time.Second
	}
	if c.Redis.PoolSize == 0 {
		c.Redis.PoolSize = 64
	}

	if c.RateLimit.FailOpenOnRedisError == nil {
		v := true
		c.RateLimit.FailOpenOnRedisError = &v
	}
	if c.RateLimit.DefaultMaxTokensReserve == 0 {
		c.RateLimit.DefaultMaxTokensReserve = 256
	}
	if c.RateLimit.KeyPrefix == "" {
		c.RateLimit.KeyPrefix = "rl"
	}
	if c.RateLimit.KeyTTL == 0 {
		c.RateLimit.KeyTTL = 2 * time.Minute
	}

	if c.Postgres.MaxConns == 0 {
		c.Postgres.MaxConns = 16
	}
	if c.Postgres.MinConns == 0 {
		c.Postgres.MinConns = 2
	}
	if c.Postgres.MaxConnLifetime == 0 {
		c.Postgres.MaxConnLifetime = 30 * time.Minute
	}
	if c.Postgres.ConnectTimeout == 0 {
		c.Postgres.ConnectTimeout = 5 * time.Second
	}

	if c.Cache.L1Enabled == nil {
		v := true
		c.Cache.L1Enabled = &v
	}
	if c.Cache.L1TTL == 0 {
		c.Cache.L1TTL = 15 * time.Minute
	}
	if c.Cache.L1KeyPrefix == "" {
		c.Cache.L1KeyPrefix = "cache:l1"
	}
	if c.Cache.L2Enabled == nil {
		v := true
		c.Cache.L2Enabled = &v
	}
	if c.Cache.L2TTL == 0 {
		c.Cache.L2TTL = 1 * time.Hour
	}
	if c.Cache.SimilarityThreshold == 0 {
		c.Cache.SimilarityThreshold = 0.95
	}
	if c.Cache.MaxTemperature == nil {
		v := 0.2
		c.Cache.MaxTemperature = &v
	}
	if c.Cache.WriteWorkers == 0 {
		c.Cache.WriteWorkers = 4
	}
	if c.Cache.WriteQueueSize == 0 {
		c.Cache.WriteQueueSize = 256
	}
	if c.Cache.Embedder.Type == "" {
		c.Cache.Embedder.Type = "mock"
	}
	if c.Cache.Embedder.Dimensions == 0 {
		c.Cache.Embedder.Dimensions = 384
	}
	if c.Cache.Embedder.Timeout == 0 {
		c.Cache.Embedder.Timeout = 5 * time.Second
	}

	if c.Guardrails.PII.Enabled == nil {
		v := true
		c.Guardrails.PII.Enabled = &v
	}
	if c.Guardrails.PII.Action == "" {
		c.Guardrails.PII.Action = "redact"
	}
	if c.Guardrails.PII.SecretAction == "" {
		c.Guardrails.PII.SecretAction = "block"
	}
	if c.Guardrails.PII.ScanOutput == nil {
		v := true
		c.Guardrails.PII.ScanOutput = &v
	}
	if c.Guardrails.PromptInjection.Enabled == nil {
		v := true
		c.Guardrails.PromptInjection.Enabled = &v
	}
	if c.Guardrails.PromptInjection.Action == "" {
		c.Guardrails.PromptInjection.Action = "block"
	}
	if c.Guardrails.PromptInjection.Threshold == 0 {
		c.Guardrails.PromptInjection.Threshold = 0.70
	}
	if c.Guardrails.Denylist.Action == "" {
		c.Guardrails.Denylist.Action = "block"
	}
	if c.Guardrails.Budget.KeyPrefix == "" {
		c.Guardrails.Budget.KeyPrefix = "budget"
	}
	if c.Guardrails.Budget.SoftAlertRatio == 0 {
		c.Guardrails.Budget.SoftAlertRatio = 0.80
	}
	if c.Guardrails.Budget.FailOpenOnRedisError == nil {
		v := true
		c.Guardrails.Budget.FailOpenOnRedisError = &v
	}
	if c.Guardrails.OutputStreamWindow == 0 {
		c.Guardrails.OutputStreamWindow = 128
	}
	if c.Guardrails.MaxMessages == 0 {
		c.Guardrails.MaxMessages = 128
	}
	if c.Guardrails.MaxPromptChars == 0 {
		c.Guardrails.MaxPromptChars = 100000
	}
	if c.Guardrails.MaxOutputTokens == 0 {
		c.Guardrails.MaxOutputTokens = 8192
	}

	for name, p := range c.Providers {
		if p.Type == ProviderTypeAnthropic && p.AnthropicVersion == "" {
			p.AnthropicVersion = "2023-06-01"
		}
		if p.Type == ProviderTypeBedrock && p.AWSRegion == "" {
			p.AWSRegion = "us-east-1"
		}
		if p.Type == ProviderTypeBedrock && p.BaseURL == "" {
			p.BaseURL = fmt.Sprintf("https://bedrock-runtime.%s.amazonaws.com", p.AWSRegion)
		}
		if p.Timeout == 0 {
			p.Timeout = 60 * time.Second
		}
		c.Providers[name] = p
	}

	for alias, route := range c.Models {
		for i := range route.Targets {
			if route.Targets[i].Priority == 0 {
				route.Targets[i].Priority = i + 1
			}
			if route.Targets[i].TTFTTimeout == 0 {
				route.Targets[i].TTFTTimeout = 5 * time.Second
			}
		}
		sort.SliceStable(route.Targets, func(i, j int) bool {
			return route.Targets[i].Priority < route.Targets[j].Priority
		})
		c.Models[alias] = route
	}
}

// Validate enforces all configuration and networking invariants.
func (c *Config) Validate() error {
	var errs []error

	if c.Transport.MaxIdleConns < 512 {
		errs = append(errs, fmt.Errorf("transport.max_idle_conns must be >= 512, got %d", c.Transport.MaxIdleConns))
	}
	if c.Transport.MaxIdleConnsPerHost < 128 {
		errs = append(errs, fmt.Errorf("transport.max_idle_conns_per_host must be >= 128, got %d", c.Transport.MaxIdleConnsPerHost))
	}
	if c.Transport.MaxConnsPerHost < 0 {
		errs = append(errs, fmt.Errorf("transport.max_conns_per_host must be >= 0, got %d", c.Transport.MaxConnsPerHost))
	}
	if c.Transport.IdleConnTimeout <= 0 {
		errs = append(errs, fmt.Errorf("transport.idle_conn_timeout must be > 0, got %s", c.Transport.IdleConnTimeout))
	}
	if c.Transport.ResponseHeaderTimeout <= 0 {
		errs = append(errs, fmt.Errorf("transport.response_header_timeout must be > 0, got %s", c.Transport.ResponseHeaderTimeout))
	}
	if c.Transport.DialTimeout <= 0 {
		errs = append(errs, fmt.Errorf("transport.dial_timeout must be > 0, got %s", c.Transport.DialTimeout))
	}

	if c.CircuitBreaker.Window <= 0 {
		errs = append(errs, fmt.Errorf("circuit_breaker.window must be > 0, got %s", c.CircuitBreaker.Window))
	}
	if c.CircuitBreaker.BucketDuration <= 0 || c.CircuitBreaker.BucketDuration > c.CircuitBreaker.Window {
		errs = append(errs, fmt.Errorf("circuit_breaker.bucket_duration must be > 0 and <= window, got %s", c.CircuitBreaker.BucketDuration))
	}
	if c.CircuitBreaker.MinSamples < 1 {
		errs = append(errs, fmt.Errorf("circuit_breaker.min_samples must be >= 1, got %d", c.CircuitBreaker.MinSamples))
	}
	if c.CircuitBreaker.MaxErrorRate <= 0 || c.CircuitBreaker.MaxErrorRate > 1 {
		errs = append(errs, fmt.Errorf("circuit_breaker.max_error_rate must be in (0, 1], got %v", c.CircuitBreaker.MaxErrorRate))
	}
	if c.CircuitBreaker.TTFTSLO <= 0 {
		errs = append(errs, fmt.Errorf("circuit_breaker.ttft_slo must be > 0, got %s", c.CircuitBreaker.TTFTSLO))
	}
	if c.CircuitBreaker.MaxSlowRate <= 0 || c.CircuitBreaker.MaxSlowRate > 1 {
		errs = append(errs, fmt.Errorf("circuit_breaker.max_slow_rate must be in (0, 1], got %v", c.CircuitBreaker.MaxSlowRate))
	}
	if c.CircuitBreaker.OpenCooldown <= 0 {
		errs = append(errs, fmt.Errorf("circuit_breaker.open_cooldown must be > 0, got %s", c.CircuitBreaker.OpenCooldown))
	}
	if c.CircuitBreaker.ProbeRequests < 1 {
		errs = append(errs, fmt.Errorf("circuit_breaker.probe_requests must be >= 1, got %d", c.CircuitBreaker.ProbeRequests))
	}

	if c.Redis.DB < 0 {
		errs = append(errs, fmt.Errorf("redis.db must be >= 0, got %d", c.Redis.DB))
	}
	if c.RateLimit.DefaultMaxTokensReserve < 0 {
		errs = append(errs, fmt.Errorf("rate_limit.default_max_tokens_reserve must be >= 0, got %d", c.RateLimit.DefaultMaxTokensReserve))
	}
	if c.RateLimit.KeyTTL <= 0 {
		errs = append(errs, fmt.Errorf("rate_limit.key_ttl must be > 0, got %s", c.RateLimit.KeyTTL))
	}
	if c.RateLimit.Enabled && strings.TrimSpace(c.Redis.Addr) == "" {
		errs = append(errs, errors.New("redis.addr must be set when rate_limit.enabled is true"))
	}
	if c.Guardrails.Enabled && c.Guardrails.Budget.Enabled && strings.TrimSpace(c.Redis.Addr) == "" {
		errs = append(errs, errors.New("redis.addr must be set when guardrails.enabled and guardrails.budget.enabled are true"))
	}

	if c.Cache.SimilarityThreshold <= 0 || c.Cache.SimilarityThreshold > 1 {
		errs = append(errs, fmt.Errorf("cache.similarity_threshold must be in (0, 1], got %v", c.Cache.SimilarityThreshold))
	}
	if c.Cache.EffectiveMaxTemperature() < 0 || c.Cache.EffectiveMaxTemperature() > 2 {
		errs = append(errs, fmt.Errorf("cache.max_temperature must be in [0, 2], got %v", c.Cache.EffectiveMaxTemperature()))
	}
	if c.Cache.L1TTL <= 0 {
		errs = append(errs, fmt.Errorf("cache.l1_ttl must be > 0, got %s", c.Cache.L1TTL))
	}
	if c.Cache.L2TTL <= 0 {
		errs = append(errs, fmt.Errorf("cache.l2_ttl must be > 0, got %s", c.Cache.L2TTL))
	}
	if c.Cache.WriteWorkers < 1 {
		errs = append(errs, fmt.Errorf("cache.write_workers must be >= 1, got %d", c.Cache.WriteWorkers))
	}
	if c.Cache.WriteQueueSize < 1 {
		errs = append(errs, fmt.Errorf("cache.write_queue_size must be >= 1, got %d", c.Cache.WriteQueueSize))
	}
	switch c.Cache.Embedder.Type {
	case "mock", "openai", "ollama":
	default:
		errs = append(errs, fmt.Errorf("cache.embedder.type %q unsupported (expected mock, openai, or ollama)", c.Cache.Embedder.Type))
	}
	if c.Cache.Embedder.Dimensions < 1 {
		errs = append(errs, fmt.Errorf("cache.embedder.dimensions must be >= 1, got %d", c.Cache.Embedder.Dimensions))
	}

	switch c.Guardrails.PII.Action {
	case "redact", "block", "audit":
	default:
		errs = append(errs, fmt.Errorf("guardrails.pii.action %q unsupported", c.Guardrails.PII.Action))
	}
	switch c.Guardrails.PII.SecretAction {
	case "redact", "block", "audit":
	default:
		errs = append(errs, fmt.Errorf("guardrails.pii.secret_action %q unsupported", c.Guardrails.PII.SecretAction))
	}
	switch c.Guardrails.PromptInjection.Action {
	case "block", "audit":
	default:
		errs = append(errs, fmt.Errorf("guardrails.prompt_injection.action %q unsupported", c.Guardrails.PromptInjection.Action))
	}
	if c.Guardrails.PromptInjection.Threshold <= 0 || c.Guardrails.PromptInjection.Threshold > 1 {
		errs = append(errs, fmt.Errorf("guardrails.prompt_injection.threshold must be in (0, 1], got %v", c.Guardrails.PromptInjection.Threshold))
	}
	switch c.Guardrails.Denylist.Action {
	case "block", "redact", "audit":
	default:
		errs = append(errs, fmt.Errorf("guardrails.denylist.action %q unsupported", c.Guardrails.Denylist.Action))
	}
	for i, pat := range c.Guardrails.Denylist.Patterns {
		if _, err := regexp.Compile(pat); err != nil {
			errs = append(errs, fmt.Errorf("guardrails.denylist.patterns[%d] invalid regex %q: %w", i, pat, err))
		}
	}
	if c.Guardrails.Budget.SoftAlertRatio <= 0 || c.Guardrails.Budget.SoftAlertRatio > 1 {
		errs = append(errs, fmt.Errorf("guardrails.budget.soft_alert_ratio must be in (0, 1], got %v", c.Guardrails.Budget.SoftAlertRatio))
	}
	if c.Guardrails.OutputStreamWindow < 0 {
		errs = append(errs, fmt.Errorf("guardrails.output_stream_window_chars must be >= 0, got %d", c.Guardrails.OutputStreamWindow))
	}
	if c.Guardrails.MaxMessages < 0 || c.Guardrails.MaxPromptChars < 0 || c.Guardrails.MaxOutputTokens < 0 {
		errs = append(errs, errors.New("guardrails request limits must be >= 0"))
	}

	if len(c.Providers) == 0 {
		errs = append(errs, errors.New("at least one provider must be configured"))
	}
	for name, p := range c.Providers {
		if strings.TrimSpace(name) == "" {
			errs = append(errs, errors.New("provider name must not be empty"))
		}
		switch p.Type {
		case ProviderTypeOpenAI, ProviderTypeOllama, ProviderTypeAnthropic, ProviderTypeBedrock:
		default:
			errs = append(errs, fmt.Errorf("provider %q has unsupported type %q", name, p.Type))
		}
		if strings.TrimSpace(p.BaseURL) == "" {
			errs = append(errs, fmt.Errorf("provider %q base_url must not be empty", name))
		}
		if p.Timeout <= 0 {
			errs = append(errs, fmt.Errorf("provider %q timeout must be > 0", name))
		}
	}

	if len(c.Models) == 0 {
		errs = append(errs, errors.New("at least one model route must be configured"))
	}
	for alias, route := range c.Models {
		if strings.TrimSpace(alias) == "" {
			errs = append(errs, errors.New("model alias must not be empty"))
		}
		if len(route.Targets) == 0 {
			errs = append(errs, fmt.Errorf("model %q must define at least one target", alias))
		}
		for i, target := range route.Targets {
			if _, ok := c.Providers[target.Provider]; !ok {
				errs = append(errs, fmt.Errorf("model %q target[%d] references unknown provider %q", alias, i, target.Provider))
			}
			if strings.TrimSpace(target.Model) == "" {
				errs = append(errs, fmt.Errorf("model %q target[%d] model name must not be empty", alias, i))
			}
			if target.TTFTTimeout <= 0 {
				errs = append(errs, fmt.Errorf("model %q target[%d] ttft_timeout must be > 0", alias, i))
			}
		}
	}

	seenTenantIDs := make(map[string]struct{}, len(c.Tenants))
	seenAPIKeys := make(map[string]string, len(c.Tenants))
	for i, t := range c.Tenants {
		if strings.TrimSpace(t.ID) == "" {
			errs = append(errs, fmt.Errorf("tenants[%d].id must not be empty", i))
		} else {
			if _, dup := seenTenantIDs[t.ID]; dup {
				errs = append(errs, fmt.Errorf("duplicate tenant id %q", t.ID))
			}
			seenTenantIDs[t.ID] = struct{}{}
		}
		if strings.TrimSpace(t.APIKey) == "" {
			errs = append(errs, fmt.Errorf("tenant %q api_key must not be empty", t.ID))
		} else if existing, dup := seenAPIKeys[t.APIKey]; dup {
			errs = append(errs, fmt.Errorf("tenant %q duplicates api_key already assigned to %q", t.ID, existing))
		} else {
			seenAPIKeys[t.APIKey] = t.ID
		}
		switch t.Tier {
		case "", "free", "pro", "enterprise":
		default:
			errs = append(errs, fmt.Errorf("tenant %q has unsupported tier %q", t.ID, t.Tier))
		}
		if t.RPMLimit < 0 || t.TPMLimit < 0 {
			errs = append(errs, fmt.Errorf("tenant %q rate limits must be >= 0", t.ID))
		}
		if t.DailyBudgetUSD < 0 {
			errs = append(errs, fmt.Errorf("tenant %q daily_budget_usd must be >= 0", t.ID))
		}
		if t.MaxOutputTokens < 0 {
			errs = append(errs, fmt.Errorf("tenant %q max_output_tokens must be >= 0", t.ID))
		}
	}

	return errors.Join(errs...)
}

// FindTenantByAPIKey returns the matching tenant if found using fixed-length constant-time comparison.
func (c *Config) FindTenantByAPIKey(apiKey string) (TenantConfig, bool) {
	if apiKey == "" {
		return TenantConfig{}, false
	}
	want := sha256.Sum256([]byte(apiKey))
	var matched TenantConfig
	found := false
	for _, t := range c.Tenants {
		if t.APIKey == "" {
			continue
		}
		got := sha256.Sum256([]byte(t.APIKey))
		if subtle.ConstantTimeCompare(want[:], got[:]) == 1 {
			matched = t
			found = true
		}
	}
	return matched, found
}
