package guardrails

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Aksh9203/omnigate/internal/config"
)

const (
	microUSDPerDollar = 1_000_000.0
	budgetTTLSeconds  = 48 * 3600 // 48h covers timezone rollover cleanly
)

var budgetAddScript = redis.NewScript(`
local key = KEYS[1]
local delta = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
local cur = redis.call("INCRBY", key, delta)
if redis.call("TTL", key) < 0 then
    redis.call("EXPIRE", key, ttl)
end
return cur
`)

// BudgetDecision reports a tenant's daily USD spend cap check.
type BudgetDecision struct {
	Allowed      bool
	LimitUSD     float64
	SpentUSD     float64
	RemainingUSD float64
	SoftAlert    bool
	FailedOpen   bool
}

// BudgetGuard enforces per-tenant daily USD spend caps atomically in Redis using integer micro-USD.
type BudgetGuard struct {
	client         redis.UniversalClient
	prefix         string
	softAlertRatio float64
	failOpen       bool
	nowFn          func() time.Time

	failOpenCount atomic.Int64
}

// NewBudgetGuard constructs a Redis-backed daily USD budget cap enforcer.
func NewBudgetGuard(client redis.UniversalClient, cfg config.BudgetGuardConfig) *BudgetGuard {
	prefix := cfg.KeyPrefix
	if prefix == "" {
		prefix = "budget"
	}
	soft := cfg.SoftAlertRatio
	if soft <= 0 || soft > 1 {
		soft = 0.80
	}
	return &BudgetGuard{
		client:         client,
		prefix:         prefix,
		softAlertRatio: soft,
		failOpen:       cfg.FailOpen(),
		nowFn:          func() time.Time { return time.Now().UTC() },
	}
}

func (b *BudgetGuard) dailyKey(tenantID string) string {
	day := b.nowFn().UTC().Format("2006-01-02")
	return fmt.Sprintf("%s:{%s}:%s", b.prefix, tenantID, day)
}

// FailOpenCount returns how many budget checks failed open due to Redis unavailability.
func (b *BudgetGuard) FailOpenCount() int64 {
	return b.failOpenCount.Load()
}

// Check verifies whether tenant still has remaining daily USD budget.
func (b *BudgetGuard) Check(ctx context.Context, tenant config.TenantConfig) (BudgetDecision, error) {
	if b == nil || tenant.DailyBudgetUSD <= 0 {
		return BudgetDecision{Allowed: true}, nil
	}

	base := BudgetDecision{
		Allowed:      true,
		LimitUSD:     tenant.DailyBudgetUSD,
		RemainingUSD: tenant.DailyBudgetUSD,
	}

	if b.client == nil {
		return b.handleRedisError(base, errors.New("redis client is nil"))
	}

	val, err := b.client.Get(ctx, b.dailyKey(tenant.ID)).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return base, nil
		}
		return b.handleRedisError(base, err)
	}

	spentMicro, err := strconv.ParseInt(val, 10, 64)
	if err != nil {
		return b.handleRedisError(base, fmt.Errorf("parse budget micro-usd: %w", err))
	}

	spentUSD := float64(spentMicro) / microUSDPerDollar
	remaining := tenant.DailyBudgetUSD - spentUSD
	if remaining < 0 {
		remaining = 0
	}

	decision := BudgetDecision{
		Allowed:      spentUSD < tenant.DailyBudgetUSD,
		LimitUSD:     tenant.DailyBudgetUSD,
		SpentUSD:     spentUSD,
		RemainingUSD: remaining,
		SoftAlert:    spentUSD >= tenant.DailyBudgetUSD*b.softAlertRatio,
	}
	return decision, nil
}

// RecordSpend atomically adds costUSD (converted to integer micro-USD) to the tenant's daily total.
func (b *BudgetGuard) RecordSpend(ctx context.Context, tenant config.TenantConfig, costUSD float64) (float64, error) {
	if b == nil || tenant.DailyBudgetUSD <= 0 || costUSD <= 0 || b.client == nil {
		return 0, nil
	}
	deltaMicro := int64(math.Round(costUSD * microUSDPerDollar))
	if deltaMicro <= 0 {
		deltaMicro = 1
	}

	res, err := budgetAddScript.Run(ctx, b.client, []string{b.dailyKey(tenant.ID)}, deltaMicro, budgetTTLSeconds).Int64()
	if err != nil {
		if b.failOpen {
			b.failOpenCount.Add(1)
			log.Printf("WARN: budget spend record failed open for tenant %q: %v", tenant.ID, err)
			return 0, nil
		}
		return 0, err
	}
	return float64(res) / microUSDPerDollar, nil
}

func (b *BudgetGuard) handleRedisError(base BudgetDecision, err error) (BudgetDecision, error) {
	if b.failOpen {
		b.failOpenCount.Add(1)
		base.Allowed = true
		base.FailedOpen = true
		log.Printf("WARN: budget guard redis error (failing open): %v", err)
		return base, nil
	}
	base.Allowed = false
	return base, err
}
