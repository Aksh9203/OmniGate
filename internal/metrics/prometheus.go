package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Aksh9203/omnigate/internal/router"
)

// Metrics owns all OmniGate Prometheus collectors on an isolated registry.
type Metrics struct {
	registry *prometheus.Registry

	RequestsTotal        *prometheus.CounterVec
	ProxyOverheadSeconds prometheus.Histogram
	TTFTSeconds          *prometheus.HistogramVec
	TokensTotal          *prometheus.CounterVec
	CostUSDTotal         *prometheus.CounterVec
	CacheSavingsUSDTotal *prometheus.CounterVec
	FailoversTotal       *prometheus.CounterVec
	CircuitBreakerState  *prometheus.GaugeVec
	RateLimitRejections  *prometheus.CounterVec
	GuardrailTriggers    *prometheus.CounterVec
	BudgetAlerts         *prometheus.CounterVec
}

// New constructs and registers all OmniGate Prometheus metric families.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		registry: reg,
		RequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "omnigate_requests_total",
			Help: "Total number of LLM completion requests processed by OmniGate.",
		}, []string{"tenant", "feature", "provider", "model_alias", "status", "cache"}),

		ProxyOverheadSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "omnigate_proxy_overhead_seconds",
			Help:    "OmniGate proxy processing overhead in seconds, excluding upstream provider wait time.",
			Buckets: []float64{0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25},
		}),

		TTFTSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "omnigate_ttft_seconds",
			Help:    "Time-To-First-Token (TTFT) latency in seconds by upstream provider and model.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0},
		}, []string{"provider", "model"}),

		TokensTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "omnigate_tokens_total",
			Help: "Total LLM tokens processed by tenant, feature, provider, and direction (input|output).",
		}, []string{"tenant", "feature", "provider", "direction"}),

		CostUSDTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "omnigate_cost_usd_total",
			Help: "Cumulative upstream LLM spend in USD by tenant, feature, and provider.",
		}, []string{"tenant", "feature", "provider"}),

		CacheSavingsUSDTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "omnigate_cache_savings_usd_total",
			Help: "Cumulative USD saved by serving responses from L1/L2 cache.",
		}, []string{"tenant", "tier"}),

		FailoversTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "omnigate_failovers_total",
			Help: "Total automatic pre-first-byte failovers between upstream providers.",
		}, []string{"from_provider", "to_provider", "reason"}),

		CircuitBreakerState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "omnigate_circuit_breaker_state",
			Help: "Current circuit breaker state per provider (0=closed, 1=half_open, 2=open).",
		}, []string{"provider"}),

		RateLimitRejections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "omnigate_ratelimit_rejections_total",
			Help: "Total HTTP 429 rate-limit rejections by tenant and limit type (rpm|tpm).",
		}, []string{"tenant", "limit_type"}),

		GuardrailTriggers: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "omnigate_guardrail_triggers_total",
			Help: "Total runtime guardrail triggers by tenant, direction (input|output), rule, and action.",
		}, []string{"tenant", "direction", "rule", "action"}),

		BudgetAlerts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "omnigate_budget_alerts_total",
			Help: "Total daily USD budget soft alerts (80%) and hard rejections (100%) by tenant.",
		}, []string{"tenant", "level"}),
	}

	reg.MustRegister(
		m.RequestsTotal,
		m.ProxyOverheadSeconds,
		m.TTFTSeconds,
		m.TokensTotal,
		m.CostUSDTotal,
		m.CacheSavingsUSDTotal,
		m.FailoversTotal,
		m.CircuitBreakerState,
		m.RateLimitRejections,
		m.GuardrailTriggers,
		m.BudgetAlerts,
	)

	return m
}

// Registry returns the underlying Prometheus registry.
func (m *Metrics) Registry() *prometheus.Registry {
	return m.registry
}

// Handler returns the HTTP handler serving GET /metrics in Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// RecordRequest increments omnigate_requests_total.
func (m *Metrics) RecordRequest(tenant, feature, provider, modelAlias string, statusCode int, cacheStatus string) {
	if m == nil {
		return
	}
	if tenant == "" {
		tenant = "unknown"
	}
	if feature == "" {
		feature = "default"
	}
	if provider == "" {
		provider = "none"
	}
	if modelAlias == "" {
		modelAlias = "unknown"
	}
	if cacheStatus == "" {
		cacheStatus = "MISS"
	}
	m.RequestsTotal.WithLabelValues(
		tenant, feature, provider, modelAlias, strconv.Itoa(statusCode), cacheStatus,
	).Inc()
}

// ObserveProxyOverhead records gateway overhead excluding upstream wait time.
func (m *Metrics) ObserveProxyOverhead(d time.Duration) {
	if m == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	m.ProxyOverheadSeconds.Observe(d.Seconds())
}

// ObserveTTFT records Time-To-First-Token latency for a provider/model.
func (m *Metrics) ObserveTTFT(provider, model string, d time.Duration) {
	if m == nil || provider == "" {
		return
	}
	if d < 0 {
		d = 0
	}
	m.TTFTSeconds.WithLabelValues(provider, model).Observe(d.Seconds())
}

// RecordTokens adds input and output token counts to omnigate_tokens_total.
func (m *Metrics) RecordTokens(tenant, feature, provider string, inputTokens, outputTokens int) {
	if m == nil {
		return
	}
	if tenant == "" {
		tenant = "unknown"
	}
	if feature == "" {
		feature = "default"
	}
	if provider == "" {
		provider = "unknown"
	}
	if inputTokens > 0 {
		m.TokensTotal.WithLabelValues(tenant, feature, provider, "input").Add(float64(inputTokens))
	}
	if outputTokens > 0 {
		m.TokensTotal.WithLabelValues(tenant, feature, provider, "output").Add(float64(outputTokens))
	}
}

// RecordCostUSD adds upstream USD spend to omnigate_cost_usd_total.
func (m *Metrics) RecordCostUSD(tenant, feature, provider string, costUSD float64) {
	if m == nil || costUSD <= 0 {
		return
	}
	if tenant == "" {
		tenant = "unknown"
	}
	if feature == "" {
		feature = "default"
	}
	if provider == "" {
		provider = "unknown"
	}
	m.CostUSDTotal.WithLabelValues(tenant, feature, provider).Add(costUSD)
}

// RecordCacheSavingsUSD adds avoided upstream spend to omnigate_cache_savings_usd_total.
func (m *Metrics) RecordCacheSavingsUSD(tenant, tier string, savedUSD float64) {
	if m == nil || savedUSD <= 0 {
		return
	}
	if tenant == "" {
		tenant = "unknown"
	}
	if tier == "" {
		tier = "HIT-L1"
	}
	m.CacheSavingsUSDTotal.WithLabelValues(tenant, tier).Add(savedUSD)
}

// RecordFailover increments omnigate_failovers_total.
func (m *Metrics) RecordFailover(fromProvider, toProvider, reason string) {
	if m == nil {
		return
	}
	if reason == "" {
		reason = "upstream_error"
	}
	m.FailoversTotal.WithLabelValues(fromProvider, toProvider, reason).Inc()
}

// SetCircuitBreakerState updates omnigate_circuit_breaker_state (0=closed, 1=half_open, 2=open).
func (m *Metrics) SetCircuitBreakerState(provider string, state router.State) {
	if m == nil || provider == "" {
		return
	}
	var val float64
	switch state {
	case router.StateClosed:
		val = 0
	case router.StateHalfOpen:
		val = 1
	case router.StateOpen:
		val = 2
	}
	m.CircuitBreakerState.WithLabelValues(provider).Set(val)
}

// SyncCircuitBreakers updates all provider circuit breaker gauges from live snapshots.
func (m *Metrics) SyncCircuitBreakers(snaps []router.CircuitSnapshot) {
	if m == nil {
		return
	}
	for _, s := range snaps {
		m.SetCircuitBreakerState(s.Provider, s.State)
	}
}

// RecordRateLimitRejection increments omnigate_ratelimit_rejections_total.
func (m *Metrics) RecordRateLimitRejection(tenant, limitType string) {
	if m == nil {
		return
	}
	if tenant == "" {
		tenant = "unknown"
	}
	if limitType == "" {
		limitType = "rpm"
	}
	m.RateLimitRejections.WithLabelValues(tenant, limitType).Inc()
}

// RecordGuardrailTrigger increments omnigate_guardrail_triggers_total.
func (m *Metrics) RecordGuardrailTrigger(tenant, direction, rule, action string) {
	if m == nil {
		return
	}
	if tenant == "" {
		tenant = "unknown"
	}
	m.GuardrailTriggers.WithLabelValues(tenant, direction, rule, action).Inc()
}

// RecordBudgetAlert increments omnigate_budget_alerts_total (level: "soft_80pct" | "hard_exceeded").
func (m *Metrics) RecordBudgetAlert(tenant, level string) {
	if m == nil {
		return
	}
	if tenant == "" {
		tenant = "unknown"
	}
	m.BudgetAlerts.WithLabelValues(tenant, level).Inc()
}
