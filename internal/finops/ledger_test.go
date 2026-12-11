package finops

import (
	"context"
	"math"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPricingRegistryCalculations(t *testing.T) {
	reg := DefaultPricingRegistry()
	if reg.Version() != DefaultPricingVersion {
		t.Fatalf("unexpected pricing version: %q", reg.Version())
	}

	// OpenAI gpt-4o-mini: $0.15/1M input, $0.60/1M output.
	// 1,000,000 input + 500,000 output = $0.15 + $0.30 = $0.45.
	cost := reg.CostUSD("openai-primary", "gpt-4o-mini", 1_000_000, 500_000)
	if math.Abs(cost-0.45) > 1e-9 {
		t.Fatalf("expected $0.45 for gpt-4o-mini, got %.9f", cost)
	}

	// Anthropic claude-3-5-haiku: $0.80/1M input, $4.00/1M output.
	saved := reg.CacheSavedUSD("anthropic-fallback", "claude-3-5-haiku-20241022", 250_000, 250_000)
	// $0.20 + $1.00 = $1.20
	if math.Abs(saved-1.20) > 1e-9 {
		t.Fatalf("expected $1.20 cache savings, got %.9f", saved)
	}

	// Local Ollama: $0.
	if local := reg.CostUSD("ollama-local", "llama3.2", 500_000, 500_000); local != 0 {
		t.Fatalf("expected $0 for ollama local model, got %.9f", local)
	}
}

func TestLedgerWorker1000ConcurrentEventsZeroDrops(t *testing.T) {
	store := NewMemoryLedgerStore()
	worker := NewLedgerWorker(store, WorkerConfig{
		BufferSize:    DefaultBufferSize,
		BatchSize:     DefaultBatchSize,
		FlushInterval: DefaultFlushInterval,
	})

	const (
		goroutines    = 20
		perGoroutine  = 50
		expectedTotal = goroutines * perGoroutine // 1,000 events
	)

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			tenant := "tenant-a"
			feature := "checkout"
			if id%2 == 1 {
				tenant = "tenant-b"
				feature = "search"
			}
			for i := 0; i < perGoroutine; i++ {
				cacheStatus := "MISS"
				cost := 0.001
				saved := 0.0
				failovers := 0
				if i%5 == 0 {
					cacheStatus = "HIT-L1"
					cost = 0
					saved = 0.001
				}
				if i%10 == 1 {
					failovers = 1
				}
				ok := worker.Record(UsageEvent{
					Timestamp:      time.Now().UTC(),
					TenantID:       tenant,
					Feature:        feature,
					ModelAlias:     "smart-fast",
					Provider:       "openai-primary",
					ActualModel:    "gpt-4o-mini",
					InputTokens:    100,
					OutputTokens:   50,
					CostUSD:        cost,
					CacheSavedUSD:  saved,
					CacheStatus:    cacheStatus,
					FailoverCount:  failovers,
					TTFTMs:         25,
					TotalLatencyMs: 80,
					StatusCode:     200,
				})
				if !ok {
					t.Errorf("worker dropped event unexpectedly")
				}
			}
		}(g)
	}
	wg.Wait()

	// Graceful shutdown MUST flush every buffered UsageEvent.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := worker.Close(ctx); err != nil {
		t.Fatalf("worker.Close failed: %v", err)
	}

	enq, flushed, dropped, errs := worker.Stats()
	if enq != expectedTotal || flushed != expectedTotal || dropped != 0 || errs != 0 {
		t.Fatalf("unexpected worker stats: enqueued=%d flushed=%d dropped=%d errs=%d", enq, flushed, dropped, errs)
	}

	rows := store.Events()
	if len(rows) != expectedTotal {
		t.Fatalf("expected %d flushed rows in store, got %d", expectedTotal, len(rows))
	}

	summary, err := store.Summary(context.Background(), 24*time.Hour)
	if err != nil {
		t.Fatalf("store.Summary failed: %v", err)
	}
	if summary.TotalRequests != expectedTotal {
		t.Fatalf("expected summary TotalRequests=%d, got %d", expectedTotal, summary.TotalRequests)
	}
	// 200 cache hits (i%5==0 -> 10 per goroutine * 20 = 200), 800 billed requests ($0.001 each = $0.80)
	if summary.CacheHitCount != 200 {
		t.Fatalf("expected 200 cache hits, got %d", summary.CacheHitCount)
	}
	if math.Abs(summary.TotalCostUSD-0.80) > 1e-6 {
		t.Fatalf("expected TotalCostUSD=0.80, got %.6f", summary.TotalCostUSD)
	}
	if math.Abs(summary.CacheSavedUSD-0.20) > 1e-6 {
		t.Fatalf("expected CacheSavedUSD=0.20, got %.6f", summary.CacheSavedUSD)
	}
	if len(summary.ByTenant) != 2 || len(summary.ByFeature) != 2 {
		t.Fatalf("expected 2 tenants and 2 features in summary, got tenants=%d features=%d", len(summary.ByTenant), len(summary.ByFeature))
	}
}

func TestUsageLedgerMigrationSQL(t *testing.T) {
	required := []string{
		"CREATE TABLE IF NOT EXISTS usage_ledger",
		"timestamp TIMESTAMPTZ NOT NULL",
		"tenant_id TEXT NOT NULL",
		"feature TEXT NOT NULL",
		"model_alias TEXT NOT NULL",
		"provider TEXT NOT NULL",
		"actual_model TEXT NOT NULL",
		"input_tokens INT",
		"output_tokens INT",
		"cost_usd DOUBLE PRECISION",
		"cache_status TEXT",
		"failover_count INT",
		"ttft_ms BIGINT",
		"total_latency_ms BIGINT",
		"status_code INT",
	}
	for _, col := range required {
		if !strings.Contains(UsageLedgerMigrationSQL, col) {
			t.Fatalf("UsageLedgerMigrationSQL missing %q", col)
		}
	}
}
