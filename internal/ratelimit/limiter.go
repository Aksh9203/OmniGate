package ratelimit

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/openai"
)

const (
	defaultKeyPrefix        = "rl"
	defaultKeyTTL           = 2 * time.Minute
	defaultMaxTokensReserve = 256
	maxInspectBodyBytes     = 10 << 20 // 10 MiB
)

// Clock supplies current timestamps for deterministic testing of token bucket refill.
type Clock interface {
	Now() time.Time
}

// RealClock delegates to time.Now.
type RealClock struct{}

// Now returns the current time.
func (RealClock) Now() time.Time { return time.Now() }

// TokenEstimator provides fast, deterministic pre-request token reservation estimates.
type TokenEstimator struct {
	DefaultMaxTokensReserve int
}

// NewTokenEstimator constructs a TokenEstimator with the given default output reservation.
func NewTokenEstimator(defaultReserve int) *TokenEstimator {
	if defaultReserve < 0 {
		defaultReserve = defaultMaxTokensReserve
	}
	return &TokenEstimator{
		DefaultMaxTokensReserve: defaultReserve,
	}
}

// EstimateText estimates tokens as len(text)/4 + maxTokensReserve (minimum 1 token).
func (e *TokenEstimator) EstimateText(text string, maxTokensReserve int) int {
	promptTokens := len(text) / 4
	if promptTokens == 0 && len(text) > 0 {
		promptTokens = 1
	}
	if maxTokensReserve < 0 {
		maxTokensReserve = 0
	}
	total := promptTokens + maxTokensReserve
	if total < 1 {
		total = 1
	}
	return total
}

// Estimate computes an upper-bound reservation for an incoming OpenAI chat request:
// sum(len(message_text))/4 + effective_max_tokens_reserve.
func (e *TokenEstimator) Estimate(req *openai.ChatCompletionRequest) int {
	if req == nil {
		return max(e.DefaultMaxTokensReserve, 1)
	}
	totalChars := 0
	for _, m := range req.Messages {
		totalChars += len(m.Content.Text())
	}
	promptTokens := totalChars / 4
	if promptTokens == 0 && totalChars > 0 {
		promptTokens = 1
	}

	reserve := e.DefaultMaxTokensReserve
	if maxTok, ok := req.EffectiveMaxTokens(); ok {
		reserve = maxTok
	}
	total := promptTokens + reserve
	if total < 1 {
		total = 1
	}
	return total
}

// Decision captures the outcome of an atomic RPM + TPM rate-limit evaluation.
type Decision struct {
	Allowed         bool
	LimitRPM        int
	RemainingRPM    int
	LimitTPM        int
	RemainingTPM    int
	RetryAfter      time.Duration
	LimitType       string // "rpm", "tpm", or ""
	EstimatedTokens int
	FailedOpen      bool
}

// RequestInfo is attached to the request context by Middleware so downstream handlers
// can reconcile actual token usage post-completion/post-stream.
type RequestInfo struct {
	Tenant          config.TenantConfig
	EstimatedTokens int
	Decision        Decision
}

type ctxKey struct{}

// WithRequestInfo attaches RequestInfo to ctx.
func WithRequestInfo(ctx context.Context, info RequestInfo) context.Context {
	return context.WithValue(ctx, ctxKey{}, info)
}

// FromContext retrieves RequestInfo placed by Middleware, if present.
func FromContext(ctx context.Context) (RequestInfo, bool) {
	info, ok := ctx.Value(ctxKey{}).(RequestInfo)
	return info, ok
}

// TenantLookupFunc extracts the authenticated TenantConfig from an HTTP request.
type TenantLookupFunc func(r *http.Request) (config.TenantConfig, bool)

// RejectionEvent describes a single 429 rate-limit rejection for telemetry hooks.
type RejectionEvent struct {
	TenantID   string
	Feature    string
	ModelAlias string
	LimitType  string
}

// Limiter enforces atomic distributed RPM + TPM rate limits via Redis Lua scripts.
type Limiter struct {
	client    redis.UniversalClient
	cfg       config.RateLimitConfig
	estimator *TokenEstimator
	clock     Clock
	keyPrefix string
	keyTTLMs  int64
	failOpen  bool

	cbMu     sync.RWMutex
	onReject func(RejectionEvent)

	failOpenCount atomic.Int64
	redisErrCount atomic.Int64
	rejectedCount atomic.Int64
}

// SetOnReject registers an optional callback invoked whenever Middleware issues a 429 rejection.
func (l *Limiter) SetOnReject(fn func(RejectionEvent)) {
	if l == nil {
		return
	}
	l.cbMu.Lock()
	l.onReject = fn
	l.cbMu.Unlock()
}

func (l *Limiter) notifyReject(ev RejectionEvent) {
	l.cbMu.RLock()
	fn := l.onReject
	l.cbMu.RUnlock()
	if fn != nil {
		fn(ev)
	}
}

// NewLimiter constructs an atomic Redis Lua dual-bucket rate limiter.
func NewLimiter(client redis.UniversalClient, cfg config.RateLimitConfig, clock Clock) *Limiter {
	if clock == nil {
		clock = RealClock{}
	}
	prefix := cfg.KeyPrefix
	if prefix == "" {
		prefix = defaultKeyPrefix
	}
	ttl := cfg.KeyTTL
	if ttl <= 0 {
		ttl = defaultKeyTTL
	}
	reserve := cfg.DefaultMaxTokensReserve
	if reserve == 0 && cfg.FailOpenOnRedisError == nil {
		reserve = defaultMaxTokensReserve
	}

	return &Limiter{
		client:    client,
		cfg:       cfg,
		estimator: NewTokenEstimator(reserve),
		clock:     clock,
		keyPrefix: prefix,
		keyTTLMs:  ttl.Milliseconds(),
		failOpen:  cfg.FailOpen(),
	}
}

// Estimator returns the Limiter's TokenEstimator.
func (l *Limiter) Estimator() *TokenEstimator { return l.estimator }

// FailOpenCount returns the number of requests allowed via fail-open due to Redis errors.
func (l *Limiter) FailOpenCount() int64 { return l.failOpenCount.Load() }

// RedisErrorCount returns the total number of Redis script errors encountered.
func (l *Limiter) RedisErrorCount() int64 { return l.redisErrCount.Load() }

// RejectedCount returns the total number of 429 rejections issued.
func (l *Limiter) RejectedCount() int64 { return l.rejectedCount.Load() }

func (l *Limiter) rpmKey(tenantID string) string {
	return fmt.Sprintf("%s:{%s}:rpm", l.keyPrefix, tenantID)
}

func (l *Limiter) tpmKey(tenantID string) string {
	return fmt.Sprintf("%s:{%s}:tpm", l.keyPrefix, tenantID)
}

// Allow atomically evaluates and deducts both RPM (1) and TPM (estimatedTokens) in one Redis EVALSHA call.
func (l *Limiter) Allow(ctx context.Context, tenant config.TenantConfig, estimatedTokens int) (Decision, error) {
	if estimatedTokens < 1 {
		estimatedTokens = 1
	}

	base := Decision{
		Allowed:         true,
		LimitRPM:        tenant.RPMLimit,
		RemainingRPM:    tenant.RPMLimit,
		LimitTPM:        tenant.TPMLimit,
		RemainingTPM:    tenant.TPMLimit,
		EstimatedTokens: estimatedTokens,
	}

	// Unlimited tenant skips Redis round-trip.
	if tenant.RPMLimit <= 0 && tenant.TPMLimit <= 0 {
		return base, nil
	}

	if l.client == nil {
		return l.handleRedisError(base, fmt.Errorf("redis client is nil"))
	}

	nowMs := l.clock.Now().UnixMilli()
	keys := []string{l.rpmKey(tenant.ID), l.tpmKey(tenant.ID)}
	res, err := DualTokenBucketScript.Run(
		ctx,
		l.client,
		keys,
		nowMs,
		tenant.RPMLimit,
		tenant.TPMLimit,
		estimatedTokens,
		l.keyTTLMs,
	).Slice()
	if err != nil {
		return l.handleRedisError(base, err)
	}
	if len(res) < 5 {
		return l.handleRedisError(base, fmt.Errorf("unexpected lua response length %d", len(res)))
	}

	allowedInt, err := toInt64(res[0])
	if err != nil {
		return l.handleRedisError(base, fmt.Errorf("parse allowed: %w", err))
	}
	remRPM, err := toInt64(res[1])
	if err != nil {
		return l.handleRedisError(base, fmt.Errorf("parse remaining_rpm: %w", err))
	}
	remTPM, err := toInt64(res[2])
	if err != nil {
		return l.handleRedisError(base, fmt.Errorf("parse remaining_tpm: %w", err))
	}
	retryAfterMs, err := toInt64(res[3])
	if err != nil {
		return l.handleRedisError(base, fmt.Errorf("parse retry_after_ms: %w", err))
	}
	limitType, _ := res[4].(string)

	decision := Decision{
		Allowed:         allowedInt == 1,
		LimitRPM:        tenant.RPMLimit,
		RemainingRPM:    int(remRPM),
		LimitTPM:        tenant.TPMLimit,
		RemainingTPM:    int(remTPM),
		RetryAfter:      time.Duration(retryAfterMs) * time.Millisecond,
		LimitType:       limitType,
		EstimatedTokens: estimatedTokens,
	}
	if !decision.Allowed {
		l.rejectedCount.Add(1)
	}
	return decision, nil
}

// Reconcile adjusts the tenant's TPM bucket post-completion by delta = actualTokens - estimatedTokens
// (refunding unused reserved tokens or debiting overage, clamped cleanly to [0, tpm_limit]).
func (l *Limiter) Reconcile(ctx context.Context, tenant config.TenantConfig, estimatedTokens, actualTokens int) (int, error) {
	if tenant.TPMLimit <= 0 {
		return 0, nil
	}
	if actualTokens < 0 {
		actualTokens = 0
	}
	if l.client == nil {
		l.redisErrCount.Add(1)
		if l.failOpen {
			l.failOpenCount.Add(1)
			return 0, nil
		}
		return 0, fmt.Errorf("redis client is nil")
	}

	nowMs := l.clock.Now().UnixMilli()
	res, err := ReconcileTokensScript.Run(
		ctx,
		l.client,
		[]string{l.tpmKey(tenant.ID)},
		nowMs,
		tenant.TPMLimit,
		estimatedTokens,
		actualTokens,
		l.keyTTLMs,
	).Slice()
	if err != nil {
		l.redisErrCount.Add(1)
		if l.failOpen {
			l.failOpenCount.Add(1)
			log.Printf("WARN: rate limit reconciliation failed open for tenant %q: %v", tenant.ID, err)
			return 0, nil
		}
		return 0, err
	}
	if len(res) == 0 {
		return 0, nil
	}
	rem, err := toInt64(res[0])
	if err != nil {
		return 0, err
	}
	return int(rem), nil
}

func (l *Limiter) handleRedisError(base Decision, err error) (Decision, error) {
	l.redisErrCount.Add(1)
	if l.failOpen {
		l.failOpenCount.Add(1)
		base.Allowed = true
		base.FailedOpen = true
		log.Printf("WARN: rate limiter redis error (failing open): %v", err)
		return base, nil
	}
	base.Allowed = false
	return base, err
}

// WriteHeaders sets standard rate-limit headers (and Retry-After on rejection) on w.
func WriteHeaders(w http.ResponseWriter, d Decision) {
	if d.LimitRPM > 0 {
		w.Header().Set("X-RateLimit-Limit-Requests", strconv.Itoa(d.LimitRPM))
		w.Header().Set("X-RateLimit-Remaining-Requests", strconv.Itoa(max(d.RemainingRPM, 0)))
	}
	if d.LimitTPM > 0 {
		w.Header().Set("X-RateLimit-Limit-Tokens", strconv.Itoa(d.LimitTPM))
		w.Header().Set("X-RateLimit-Remaining-Tokens", strconv.Itoa(max(d.RemainingTPM, 0)))
	}
	if !d.Allowed {
		retrySecs := int(math.Ceil(d.RetryAfter.Seconds()))
		if retrySecs < 1 {
			retrySecs = 1
		}
		w.Header().Set("Retry-After", strconv.Itoa(retrySecs))
	}
}

// Middleware returns an http.Handler middleware that enforces per-tenant RPM + TPM rate limits
// on POST /v1/chat/completions, setting standard X-RateLimit-* headers and returning 429 on excess.
func (l *Limiter) Middleware(lookup TenantLookupFunc) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if l == nil || lookup == nil {
				next.ServeHTTP(w, r)
				return
			}

			tenant, ok := lookup(r)
			if !ok {
				// Let downstream authentication return 401 without touching Redis.
				next.ServeHTTP(w, r)
				return
			}

			bodyBytes, err := io.ReadAll(io.LimitReader(r.Body, maxInspectBodyBytes))
			_ = r.Body.Close()
			r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
			if err != nil {
				next.ServeHTTP(w, r)
				return
			}

			var req openai.ChatCompletionRequest
			if err := json.Unmarshal(bodyBytes, &req); err != nil {
				// Let downstream handler return canonical 400 invalid_json.
				next.ServeHTTP(w, r)
				return
			}

			estimated := l.estimator.Estimate(&req)
			decision, err := l.Allow(r.Context(), tenant, estimated)
			if err != nil {
				// Only reached when fail_open_on_redis_error is explicitly false.
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(openai.NewErrorResponse(
					"rate limiter backend unavailable",
					"server_error",
					"rate_limit_unavailable",
				))
				return
			}

			WriteHeaders(w, decision)

			if !decision.Allowed {
				feature := strings.TrimSpace(r.Header.Get("X-Feature"))
				if feature == "" {
					feature = "default"
				}
				l.notifyReject(RejectionEvent{
					TenantID:   tenant.ID,
					Feature:    feature,
					ModelAlias: req.Model,
					LimitType:  decision.LimitType,
				})
				msg := fmt.Sprintf("rate limit exceeded (%s quota)", decision.LimitType)
				if decision.LimitType == "" {
					msg = "rate limit exceeded"
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				_ = json.NewEncoder(w).Encode(openai.NewErrorResponse(
					msg,
					"rate_limit_error",
					"rate_limit_exceeded",
				))
				return
			}

			ctx := WithRequestInfo(r.Context(), RequestInfo{
				Tenant:          tenant,
				EstimatedTokens: estimated,
				Decision:        decision,
			})
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func toInt64(v any) (int64, error) {
	switch n := v.(type) {
	case int64:
		return n, nil
	case int:
		return int64(n), nil
	case float64:
		return int64(n), nil
	case string:
		return strconv.ParseInt(n, 10, 64)
	default:
		return 0, fmt.Errorf("unsupported redis numeric type %T", v)
	}
}
