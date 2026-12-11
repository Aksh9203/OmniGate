package finops

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// DefaultBufferSize is the buffered channel capacity for non-blocking hot-path metering.
	DefaultBufferSize = 4096
	// DefaultBatchSize flushes once 200 UsageEvents have accumulated.
	DefaultBatchSize = 200
	// DefaultFlushInterval flushes accumulated events every 500ms.
	DefaultFlushInterval = 500 * time.Millisecond
)

// UsageLedgerMigrationSQL creates the durable FinOps usage_ledger table and analytical indexes.
const UsageLedgerMigrationSQL = `
CREATE TABLE IF NOT EXISTS usage_ledger (
    id BIGSERIAL PRIMARY KEY,
    timestamp TIMESTAMPTZ NOT NULL,
    tenant_id TEXT NOT NULL,
    feature TEXT NOT NULL,
    model_alias TEXT NOT NULL,
    provider TEXT NOT NULL,
    actual_model TEXT NOT NULL,
    input_tokens INT NOT NULL DEFAULT 0,
    output_tokens INT NOT NULL DEFAULT 0,
    cost_usd DOUBLE PRECISION NOT NULL DEFAULT 0,
    cache_saved_usd DOUBLE PRECISION NOT NULL DEFAULT 0,
    cache_status TEXT NOT NULL DEFAULT 'MISS',
    failover_count INT NOT NULL DEFAULT 0,
    ttft_ms BIGINT NOT NULL DEFAULT 0,
    total_latency_ms BIGINT NOT NULL DEFAULT 0,
    status_code INT NOT NULL DEFAULT 200
);

CREATE INDEX IF NOT EXISTS idx_usage_ledger_timestamp
    ON usage_ledger (timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_usage_ledger_tenant_ts
    ON usage_ledger (tenant_id, timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_usage_ledger_feature_ts
    ON usage_ledger (feature, timestamp DESC);
`

// UsageEvent captures complete telemetry & FinOps accounting for a single gateway request.
type UsageEvent struct {
	Timestamp      time.Time `json:"timestamp"`
	TenantID       string    `json:"tenant_id"`
	Feature        string    `json:"feature"`
	ModelAlias     string    `json:"model_alias"`
	Provider       string    `json:"provider"`
	ActualModel    string    `json:"actual_model"`
	InputTokens    int       `json:"input_tokens"`
	OutputTokens   int       `json:"output_tokens"`
	CostUSD        float64   `json:"cost_usd"`
	CacheSavedUSD  float64   `json:"cache_saved_usd"`
	CacheStatus    string    `json:"cache_status"`
	FailoverCount  int       `json:"failover_count"`
	TTFTMs         int64     `json:"ttft_ms"`
	TotalLatencyMs int64     `json:"total_latency_ms"`
	StatusCode     int       `json:"status_code"`
}

// SpendBreakdown aggregates spend, token counts, and request volume for a grouping key.
type SpendBreakdown struct {
	Key           string  `json:"key"`
	Requests      int64   `json:"requests"`
	InputTokens   int64   `json:"input_tokens"`
	OutputTokens  int64   `json:"output_tokens"`
	CostUSD       float64 `json:"cost_usd"`
	CacheSavedUSD float64 `json:"cache_saved_usd"`
}

// FinOpsSummary is returned by GET /admin/finops/summary?window=24h.
type FinOpsSummary struct {
	Window          string           `json:"window"`
	PricingVersion  string           `json:"pricing_version"`
	TotalRequests   int64            `json:"total_requests"`
	TotalCostUSD    float64          `json:"total_cost_usd"`
	CacheSavedUSD   float64          `json:"cache_saved_usd"`
	CacheHitCount   int64            `json:"cache_hit_count"`
	CacheHitRate    float64          `json:"cache_hit_rate"`
	FailoverCount   int64            `json:"failover_count"`
	FailoverRate    float64          `json:"failover_rate"`
	ByTenant        []SpendBreakdown `json:"by_tenant"`
	ByFeature       []SpendBreakdown `json:"by_feature"`
	ByProvider      []SpendBreakdown `json:"by_provider"`
}

// LedgerStore abstracts durable usage_ledger storage (PostgreSQL or in-memory store).
type LedgerStore interface {
	Migrate(ctx context.Context) error
	InsertBatch(ctx context.Context, events []UsageEvent) error
	Summary(ctx context.Context, window time.Duration) (*FinOpsSummary, error)
}

// WorkerConfig tunes the asynchronous batch-writer goroutine.
type WorkerConfig struct {
	BufferSize    int
	BatchSize     int
	FlushInterval time.Duration
	FlushTimeout  time.Duration
}

// LedgerWorker drains UsageEvents from a buffered channel and batch-inserts them asynchronously
// so PostgreSQL I/O NEVER blocks the request hot path.
type LedgerWorker struct {
	store         LedgerStore
	batchSize     int
	flushInterval time.Duration
	flushTimeout  time.Duration

	mu        sync.RWMutex
	closed    bool
	ch        chan UsageEvent
	done      chan struct{}
	closeOnce sync.Once

	enqueued    atomic.Int64
	flushed     atomic.Int64
	dropped     atomic.Int64
	flushErrors atomic.Int64
}

// NewLedgerWorker creates and starts the background batch-writer goroutine.
func NewLedgerWorker(store LedgerStore, cfg WorkerConfig) *LedgerWorker {
	if cfg.BufferSize <= 0 {
		cfg.BufferSize = DefaultBufferSize
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = DefaultBatchSize
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = DefaultFlushInterval
	}
	if cfg.FlushTimeout <= 0 {
		cfg.FlushTimeout = 5 * time.Second
	}

	w := &LedgerWorker{
		store:         store,
		batchSize:     cfg.BatchSize,
		flushInterval: cfg.FlushInterval,
		flushTimeout:  cfg.FlushTimeout,
		ch:            make(chan UsageEvent, cfg.BufferSize),
		done:          make(chan struct{}),
	}

	go w.run()
	return w
}

// Record pushes a UsageEvent onto the buffered channel without ever blocking the caller.
// Returns false if the worker is closed or the buffer is full.
func (w *LedgerWorker) Record(ev UsageEvent) bool {
	if w == nil {
		return false
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	if ev.Feature == "" {
		ev.Feature = "default"
	}
	if ev.CacheStatus == "" {
		ev.CacheStatus = "MISS"
	}

	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		w.dropped.Add(1)
		return false
	}
	select {
	case w.ch <- ev:
		w.enqueued.Add(1)
		return true
	default:
		w.dropped.Add(1)
		return false
	}
}

// Close closes the ingestion channel and waits for the background worker to flush all remaining
// buffered UsageEvents (or until ctx expires). Safe to invoke on SIGTERM.
func (w *LedgerWorker) Close(ctx context.Context) error {
	if w == nil {
		return nil
	}
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closed = true
		close(w.ch)
		w.mu.Unlock()
	})

	if ctx == nil {
		<-w.done
		return nil
	}
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Summary queries aggregated FinOps spend metrics over the requested time window.
func (w *LedgerWorker) Summary(ctx context.Context, window time.Duration) (*FinOpsSummary, error) {
	if w == nil || w.store == nil {
		return &FinOpsSummary{
			Window:         window.String(),
			PricingVersion: DefaultPricingVersion,
			ByTenant:       []SpendBreakdown{},
			ByFeature:      []SpendBreakdown{},
			ByProvider:     []SpendBreakdown{},
		}, nil
	}
	return w.store.Summary(ctx, window)
}

// Stats returns async pipeline counters.
func (w *LedgerWorker) Stats() (enqueued, flushed, dropped, flushErrors int64) {
	return w.enqueued.Load(), w.flushed.Load(), w.dropped.Load(), w.flushErrors.Load()
}

func (w *LedgerWorker) run() {
	defer close(w.done)

	ticker := time.NewTicker(w.flushInterval)
	defer ticker.Stop()

	batch := make([]UsageEvent, 0, w.batchSize)

	flush := func() {
		if len(batch) == 0 {
			return
		}
		if w.store != nil {
			ctx, cancel := context.WithTimeout(context.Background(), w.flushTimeout)
			err := w.store.InsertBatch(ctx, batch)
			cancel()
			if err != nil {
				w.flushErrors.Add(1)
				log.Printf("WARN: finops usage_ledger batch insert failed (%d events): %v", len(batch), err)
			} else {
				w.flushed.Add(int64(len(batch)))
			}
		} else {
			w.flushed.Add(int64(len(batch)))
		}
		batch = batch[:0]
	}

	for {
		select {
		case ev, ok := <-w.ch:
			if !ok {
				flush()
				return
			}
			batch = append(batch, ev)
			if len(batch) >= w.batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

// PgLedgerStore persists UsageEvents to PostgreSQL using pgx.CopyFrom batch inserts.
type PgLedgerStore struct {
	pool *pgxpool.Pool
}

// NewPgLedgerStore wraps a pgxpool.Pool for FinOps usage_ledger persistence.
func NewPgLedgerStore(pool *pgxpool.Pool) *PgLedgerStore {
	return &PgLedgerStore{pool: pool}
}

// Migrate idempotently creates the usage_ledger table and indexes.
func (s *PgLedgerStore) Migrate(ctx context.Context) error {
	if s == nil || s.pool == nil {
		return errors.New("pg ledger store pool is nil")
	}
	if _, err := s.pool.Exec(ctx, UsageLedgerMigrationSQL); err != nil {
		return fmt.Errorf("migrate usage_ledger schema: %w", err)
	}
	return nil
}

// InsertBatch bulk-inserts a batch of UsageEvents using PostgreSQL COPY protocol.
func (s *PgLedgerStore) InsertBatch(ctx context.Context, events []UsageEvent) error {
	if s == nil || s.pool == nil || len(events) == 0 {
		return nil
	}
	columns := []string{
		"timestamp", "tenant_id", "feature", "model_alias", "provider", "actual_model",
		"input_tokens", "output_tokens", "cost_usd", "cache_saved_usd",
		"cache_status", "failover_count", "ttft_ms", "total_latency_ms", "status_code",
	}
	_, err := s.pool.CopyFrom(
		ctx,
		pgx.Identifier{"usage_ledger"},
		columns,
		pgx.CopyFromSlice(len(events), func(i int) ([]any, error) {
			ev := events[i]
			return []any{
				ev.Timestamp, ev.TenantID, ev.Feature, ev.ModelAlias, ev.Provider, ev.ActualModel,
				ev.InputTokens, ev.OutputTokens, ev.CostUSD, ev.CacheSavedUSD,
				ev.CacheStatus, ev.FailoverCount, ev.TTFTMs, ev.TotalLatencyMs, ev.StatusCode,
			}, nil
		}),
	)
	if err != nil {
		return fmt.Errorf("copy into usage_ledger: %w", err)
	}
	return nil
}

// Summary aggregates spend by tenant, feature, provider, cache savings, and failover rate over window.
func (s *PgLedgerStore) Summary(ctx context.Context, window time.Duration) (*FinOpsSummary, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("pg ledger store pool is nil")
	}
	if window <= 0 {
		window = 24 * time.Hour
	}
	since := time.Now().UTC().Add(-window)

	out := &FinOpsSummary{
		Window:         window.String(),
		PricingVersion: DefaultPricingVersion,
	}

	const totalsSQL = `
SELECT
    COUNT(*)::BIGINT,
    COALESCE(SUM(cost_usd), 0),
    COALESCE(SUM(cache_saved_usd), 0),
    COALESCE(SUM(CASE WHEN cache_status IN ('HIT-L1', 'HIT-L2') THEN 1 ELSE 0 END), 0)::BIGINT,
    COALESCE(SUM(CASE WHEN failover_count > 0 THEN 1 ELSE 0 END), 0)::BIGINT
FROM usage_ledger
WHERE timestamp >= $1`

	if err := s.pool.QueryRow(ctx, totalsSQL, since).Scan(
		&out.TotalRequests,
		&out.TotalCostUSD,
		&out.CacheSavedUSD,
		&out.CacheHitCount,
		&out.FailoverCount,
	); err != nil {
		return nil, fmt.Errorf("query usage_ledger totals: %w", err)
	}

	if out.TotalRequests > 0 {
		out.CacheHitRate = float64(out.CacheHitCount) / float64(out.TotalRequests)
		out.FailoverRate = float64(out.FailoverCount) / float64(out.TotalRequests)
	}

	var err error
	if out.ByTenant, err = s.queryBreakdown(ctx, "tenant_id", since); err != nil {
		return nil, err
	}
	if out.ByFeature, err = s.queryBreakdown(ctx, "feature", since); err != nil {
		return nil, err
	}
	if out.ByProvider, err = s.queryBreakdown(ctx, "provider", since); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *PgLedgerStore) queryBreakdown(ctx context.Context, column string, since time.Time) ([]SpendBreakdown, error) {
	var q string
	switch column {
	case "tenant_id":
		q = `SELECT tenant_id, COUNT(*)::BIGINT, COALESCE(SUM(input_tokens),0)::BIGINT, COALESCE(SUM(output_tokens),0)::BIGINT, COALESCE(SUM(cost_usd),0), COALESCE(SUM(cache_saved_usd),0) FROM usage_ledger WHERE timestamp >= $1 GROUP BY tenant_id ORDER BY SUM(cost_usd) DESC, tenant_id ASC`
	case "feature":
		q = `SELECT feature, COUNT(*)::BIGINT, COALESCE(SUM(input_tokens),0)::BIGINT, COALESCE(SUM(output_tokens),0)::BIGINT, COALESCE(SUM(cost_usd),0), COALESCE(SUM(cache_saved_usd),0) FROM usage_ledger WHERE timestamp >= $1 GROUP BY feature ORDER BY SUM(cost_usd) DESC, feature ASC`
	case "provider":
		q = `SELECT provider, COUNT(*)::BIGINT, COALESCE(SUM(input_tokens),0)::BIGINT, COALESCE(SUM(output_tokens),0)::BIGINT, COALESCE(SUM(cost_usd),0), COALESCE(SUM(cache_saved_usd),0) FROM usage_ledger WHERE timestamp >= $1 GROUP BY provider ORDER BY SUM(cost_usd) DESC, provider ASC`
	default:
		return nil, fmt.Errorf("unsupported breakdown column %q", column)
	}

	rows, err := s.pool.Query(ctx, q, since)
	if err != nil {
		return nil, fmt.Errorf("query usage_ledger breakdown by %s: %w", column, err)
	}
	defer rows.Close()

	result := make([]SpendBreakdown, 0)
	for rows.Next() {
		var b SpendBreakdown
		if err := rows.Scan(&b.Key, &b.Requests, &b.InputTokens, &b.OutputTokens, &b.CostUSD, &b.CacheSavedUSD); err != nil {
			return nil, fmt.Errorf("scan breakdown row: %w", err)
		}
		result = append(result, b)
	}
	return result, rows.Err()
}

// MemoryLedgerStore is a thread-safe pure-Go LedgerStore for zero-Docker unit/E2E testing
// and graceful local operation when PostgreSQL is unavailable.
type MemoryLedgerStore struct {
	mu      sync.RWMutex
	events  []UsageEvent
	batches int64
}

// NewMemoryLedgerStore creates an in-memory LedgerStore.
func NewMemoryLedgerStore() *MemoryLedgerStore {
	return &MemoryLedgerStore{}
}

func (m *MemoryLedgerStore) Migrate(_ context.Context) error { return nil }

func (m *MemoryLedgerStore) InsertBatch(_ context.Context, events []UsageEvent) error {
	if len(events) == 0 {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, events...)
	m.batches++
	return nil
}

// Events returns a copy of all flushed events (for tests).
func (m *MemoryLedgerStore) Events() []UsageEvent {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cp := make([]UsageEvent, len(m.events))
	copy(cp, m.events)
	return cp
}

// BatchCount returns the number of InsertBatch calls received.
func (m *MemoryLedgerStore) BatchCount() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.batches
}

// Summary aggregates spend metrics over window from in-memory flushed events.
func (m *MemoryLedgerStore) Summary(_ context.Context, window time.Duration) (*FinOpsSummary, error) {
	if window <= 0 {
		window = 24 * time.Hour
	}
	cutoff := time.Now().UTC().Add(-window)

	m.mu.RLock()
	defer m.mu.RUnlock()

	out := &FinOpsSummary{
		Window:         window.String(),
		PricingVersion: DefaultPricingVersion,
	}

	byTenant := make(map[string]*SpendBreakdown)
	byFeature := make(map[string]*SpendBreakdown)
	byProvider := make(map[string]*SpendBreakdown)

	acc := func(dst map[string]*SpendBreakdown, key string, ev UsageEvent) {
		if key == "" {
			key = "unknown"
		}
		b, ok := dst[key]
		if !ok {
			b = &SpendBreakdown{Key: key}
			dst[key] = b
		}
		b.Requests++
		b.InputTokens += int64(ev.InputTokens)
		b.OutputTokens += int64(ev.OutputTokens)
		b.CostUSD += ev.CostUSD
		b.CacheSavedUSD += ev.CacheSavedUSD
	}

	for _, ev := range m.events {
		if ev.Timestamp.Before(cutoff) {
			continue
		}
		out.TotalRequests++
		out.TotalCostUSD += ev.CostUSD
		out.CacheSavedUSD += ev.CacheSavedUSD
		if ev.CacheStatus == "HIT-L1" || ev.CacheStatus == "HIT-L2" {
			out.CacheHitCount++
		}
		if ev.FailoverCount > 0 {
			out.FailoverCount++
		}
		acc(byTenant, ev.TenantID, ev)
		acc(byFeature, ev.Feature, ev)
		acc(byProvider, ev.Provider, ev)
	}

	if out.TotalRequests > 0 {
		out.CacheHitRate = float64(out.CacheHitCount) / float64(out.TotalRequests)
		out.FailoverRate = float64(out.FailoverCount) / float64(out.TotalRequests)
	}
	out.ByTenant = mapToSortedSlice(byTenant)
	out.ByFeature = mapToSortedSlice(byFeature)
	out.ByProvider = mapToSortedSlice(byProvider)
	return out, nil
}

func mapToSortedSlice(m map[string]*SpendBreakdown) []SpendBreakdown {
	out := make([]SpendBreakdown, 0, len(m))
	for _, b := range m {
		out = append(out, *b)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CostUSD != out[j].CostUSD {
			return out[i].CostUSD > out[j].CostUSD
		}
		return out[i].Key < out[j].Key
	})
	return out
}
