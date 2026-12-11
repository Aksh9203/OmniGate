package ratelimit

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/openai"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(t time.Time) *fakeClock {
	return &fakeClock{now: t}
}

func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	f.now = f.now.Add(d)
	f.mu.Unlock()
}

func newTestRedis(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{
		Addr:     mr.Addr(),
		PoolSize: 64,
	})
	t.Cleanup(func() {
		_ = rdb.Close()
	})
	return mr, rdb
}

func TestTokenEstimator(t *testing.T) {
	est := NewTokenEstimator(256)

	if got := est.EstimateText(strings.Repeat("a", 40), 100); got != 110 {
		t.Fatalf("expected 40/4 + 100 = 110, got %d", got)
	}

	maxTok := 128
	req := &openai.ChatCompletionRequest{
		Model: "smart-fast",
		Messages: []openai.Message{
			{Role: "user", Content: openai.StringContent(strings.Repeat("x", 80))}, // 20 prompt tokens
		},
		MaxTokens: &maxTok,
	}
	if got := est.Estimate(req); got != 148 {
		t.Fatalf("expected 80/4 + 128 = 148, got %d", got)
	}

	reqDefault := &openai.ChatCompletionRequest{
		Model: "smart-fast",
		Messages: []openai.Message{
			{Role: "user", Content: openai.StringContent(strings.Repeat("y", 40))}, // 10 prompt tokens
		},
	}
	if got := est.Estimate(reqDefault); got != 266 {
		t.Fatalf("expected 40/4 + 256 = 266, got %d", got)
	}
}

func TestConcurrency50GoroutinesRPM10(t *testing.T) {
	_, rdb := newTestRedis(t)
	clk := newFakeClock(time.Unix(1700000000, 0))
	failOpen := false
	lim := NewLimiter(rdb, config.RateLimitConfig{
		Enabled:                 true,
		FailOpenOnRedisError:    &failOpen,
		DefaultMaxTokensReserve: 10,
		KeyPrefix:               "rl",
		KeyTTL:                  2 * time.Minute,
	}, clk)

	tenant := config.TenantConfig{
		ID:       "tenant-burst",
		RPMLimit: 10,
		TPMLimit: 100000,
	}

	const totalGoroutines = 50
	start := make(chan struct{})
	var (
		wg       sync.WaitGroup
		allowed  atomic.Int64
		rejected atomic.Int64
		errCount atomic.Int64
	)

	for i := 0; i < totalGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			d, err := lim.Allow(context.Background(), tenant, 10)
			if err != nil {
				errCount.Add(1)
				return
			}
			if d.Allowed {
				allowed.Add(1)
			} else {
				if d.LimitType != "rpm" || d.RetryAfter <= 0 {
					errCount.Add(1)
				}
				rejected.Add(1)
			}
		}()
	}

	close(start)
	wg.Wait()

	if errCount.Load() != 0 {
		t.Fatalf("unexpected errors during burst test: %d", errCount.Load())
	}
	if allowed.Load() != 10 {
		t.Fatalf("expected EXACTLY 10 allowed requests, got %d", allowed.Load())
	}
	if rejected.Load() != 40 {
		t.Fatalf("expected EXACTLY 40 rejected requests (429), got %d", rejected.Load())
	}
}

func TestTPMRejectionDoesNotDeductRPMToken(t *testing.T) {
	_, rdb := newTestRedis(t)
	clk := newFakeClock(time.Unix(1700000000, 0))
	failOpen := false
	lim := NewLimiter(rdb, config.RateLimitConfig{
		Enabled:              true,
		FailOpenOnRedisError: &failOpen,
		KeyPrefix:            "rl",
		KeyTTL:               2 * time.Minute,
	}, clk)

	tenant := config.TenantConfig{
		ID:       "tenant-tpm",
		RPMLimit: 10,
		TPMLimit: 500,
	}

	// Request 1: reserves 450 tokens -> allowed (9 RPM left, 50 TPM left).
	d1, err := lim.Allow(context.Background(), tenant, 450)
	if err != nil {
		t.Fatalf("req 1 error: %v", err)
	}
	if !d1.Allowed || d1.RemainingRPM != 9 || d1.RemainingTPM != 50 {
		t.Fatalf("unexpected req 1 decision: %+v", d1)
	}

	// Request 2: needs 100 tokens (> 50 TPM remaining) -> rejected on TPM, MUST NOT deduct RPM!
	d2, err := lim.Allow(context.Background(), tenant, 100)
	if err != nil {
		t.Fatalf("req 2 error: %v", err)
	}
	if d2.Allowed {
		t.Fatalf("expected req 2 rejected for TPM exhaustion, got %+v", d2)
	}
	if d2.LimitType != "tpm" {
		t.Fatalf("expected limit_type='tpm', got %q", d2.LimitType)
	}
	if d2.RemainingRPM != 9 {
		t.Fatalf("TPM rejection must NOT deduct RPM token: expected RemainingRPM=9, got %d", d2.RemainingRPM)
	}
	if d2.RemainingTPM != 50 {
		t.Fatalf("TPM rejection must NOT deduct TPM tokens: expected RemainingTPM=50, got %d", d2.RemainingTPM)
	}
	if d2.RetryAfter <= 0 {
		t.Fatalf("expected positive RetryAfter on TPM rejection, got %s", d2.RetryAfter)
	}

	// Request 3: needs 40 tokens (<= 50 TPM remaining) -> allowed; RPM drops 9 -> 8 (proving req 2 didn't touch RPM!).
	d3, err := lim.Allow(context.Background(), tenant, 40)
	if err != nil {
		t.Fatalf("req 3 error: %v", err)
	}
	if !d3.Allowed || d3.RemainingRPM != 8 || d3.RemainingTPM != 10 {
		t.Fatalf("unexpected req 3 decision: %+v", d3)
	}
}

func TestPostStreamReconciliationRefundAndOverageClamping(t *testing.T) {
	_, rdb := newTestRedis(t)
	clk := newFakeClock(time.Unix(1700000000, 0))
	failOpen := false
	lim := NewLimiter(rdb, config.RateLimitConfig{
		Enabled:              true,
		FailOpenOnRedisError: &failOpen,
		KeyPrefix:            "rl",
		KeyTTL:               2 * time.Minute,
	}, clk)

	tenant := config.TenantConfig{
		ID:       "tenant-reconcile",
		RPMLimit: 60,
		TPMLimit: 1000,
	}

	// Reserve 600 tokens -> 400 remaining.
	d1, err := lim.Allow(context.Background(), tenant, 600)
	if err != nil || !d1.Allowed || d1.RemainingTPM != 400 {
		t.Fatalf("unexpected reserve decision: %+v err=%v", d1, err)
	}

	// Actual completion used only 150 tokens -> refund 450 tokens -> 850 remaining.
	rem, err := lim.Reconcile(context.Background(), tenant, 600, 150)
	if err != nil {
		t.Fatalf("reconcile refund failed: %v", err)
	}
	if rem != 850 {
		t.Fatalf("expected 850 TPM remaining after refunding 450 tokens, got %d", rem)
	}

	// Verify next request can immediately use the refunded tokens (e.g. 800 tokens).
	d2, err := lim.Allow(context.Background(), tenant, 800)
	if err != nil || !d2.Allowed || d2.RemainingTPM != 50 {
		t.Fatalf("expected 800-token request to succeed using refunded tokens, got %+v err=%v", d2, err)
	}

	// Overage debit: actual 950 > estimated 800 (delta +150) -> 50 - 150 clamped to 0.
	rem, err = lim.Reconcile(context.Background(), tenant, 800, 950)
	if err != nil {
		t.Fatalf("reconcile overage failed: %v", err)
	}
	if rem != 0 {
		t.Fatalf("expected overage clamped to 0, got %d", rem)
	}

	// Oversized refund clamps cleanly to capacity (1000).
	rem, err = lim.Reconcile(context.Background(), tenant, 5000, 0)
	if err != nil {
		t.Fatalf("reconcile clamp-to-max failed: %v", err)
	}
	if rem != 1000 {
		t.Fatalf("expected refund clamped to capacity 1000, got %d", rem)
	}
}

func TestSubSecondSmoothRefill(t *testing.T) {
	_, rdb := newTestRedis(t)
	clk := newFakeClock(time.Unix(1700000000, 0))
	lim := NewLimiter(rdb, config.RateLimitConfig{Enabled: true, KeyPrefix: "rl", KeyTTL: time.Minute}, clk)

	tenant := config.TenantConfig{
		ID:       "tenant-refill",
		RPMLimit: 60, // 1 request per 1000ms
		TPMLimit: 60000,
	}

	// Drain all 60 RPM tokens at t=0.
	for i := 0; i < 60; i++ {
		d, err := lim.Allow(context.Background(), tenant, 10)
		if err != nil || !d.Allowed {
			t.Fatalf("req %d should succeed, got %+v err=%v", i, d, err)
		}
	}

	// Advance 500ms -> 0.5 RPM tokens -> still rejected, retry_after ~500ms.
	clk.Advance(500 * time.Millisecond)
	d, err := lim.Allow(context.Background(), tenant, 10)
	if err != nil || d.Allowed {
		t.Fatalf("expected rejection at 500ms refill, got %+v err=%v", d, err)
	}
	if d.RetryAfter != 500*time.Millisecond {
		t.Fatalf("expected RetryAfter=500ms, got %s", d.RetryAfter)
	}

	// Advance another 500ms (1000ms total) -> 1.0 RPM token refilled -> allowed!
	clk.Advance(500 * time.Millisecond)
	d, err = lim.Allow(context.Background(), tenant, 10)
	if err != nil || !d.Allowed {
		t.Fatalf("expected allow after 1000ms smooth refill, got %+v err=%v", d, err)
	}
}

func TestRedisDownFailOpenAndFailClosed(t *testing.T) {
	mr, rdb := newTestRedis(t)
	mr.Close() // Simulate Redis outage.

	tenant := config.TenantConfig{ID: "tenant-down", RPMLimit: 10, TPMLimit: 1000}

	// Default: fail_open_on_redis_error = true.
	failOpenTrue := true
	limOpen := NewLimiter(rdb, config.RateLimitConfig{
		Enabled:              true,
		FailOpenOnRedisError: &failOpenTrue,
	}, nil)
	d, err := limOpen.Allow(context.Background(), tenant, 50)
	if err != nil {
		t.Fatalf("fail-open should not return error, got %v", err)
	}
	if !d.Allowed || !d.FailedOpen {
		t.Fatalf("expected Allowed=true FailedOpen=true, got %+v", d)
	}
	if limOpen.FailOpenCount() != 1 {
		t.Fatalf("expected FailOpenCount=1, got %d", limOpen.FailOpenCount())
	}

	// Strict mode: fail_open_on_redis_error = false -> 503 via middleware.
	failOpenFalse := false
	limClosed := NewLimiter(rdb, config.RateLimitConfig{
		Enabled:              true,
		FailOpenOnRedisError: &failOpenFalse,
	}, nil)

	handler := limClosed.Middleware(func(_ *http.Request) (config.TenantConfig, bool) {
		return tenant, true
	})(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"smart-fast","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when Redis is down and fail-open=false, got %d", rec.Code)
	}
}
