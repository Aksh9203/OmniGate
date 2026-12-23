package gateway

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Aksh9203/omnigate/internal/cache"
	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/finops"
	"github.com/Aksh9203/omnigate/internal/guardrails"
	"github.com/Aksh9203/omnigate/internal/metrics"
	"github.com/Aksh9203/omnigate/internal/openai"
	"github.com/Aksh9203/omnigate/internal/provider"
	"github.com/Aksh9203/omnigate/internal/ratelimit"
	"github.com/Aksh9203/omnigate/internal/router"
)

const maxRequestBodyBytes = 10 << 20 // 10 MiB

// Option configures optional Gateway subsystems (rate limiter, cache, guardrails, telemetry, FinOps).
type Option func(*Gateway)

// WithRateLimiter attaches an atomic Redis Lua dual-bucket rate limiter to the Gateway.
func WithRateLimiter(l *ratelimit.Limiter) Option {
	return func(g *Gateway) {
		g.limiter = l
	}
}

// WithCache attaches a tenant-isolated Two-Tier (Redis L1 + pgvector L2) cache manager.
func WithCache(m *cache.Manager) Option {
	return func(g *Gateway) {
		g.cache = m
	}
}

// WithGuardrails attaches the input/output DLP, prompt injection, and SSE output guardrail engine.
func WithGuardrails(e *guardrails.Engine) Option {
	return func(g *Gateway) {
		g.guardrails = e
	}
}

// WithBudgetGuard attaches the Redis-backed daily USD spend cap enforcer.
func WithBudgetGuard(b *guardrails.BudgetGuard) Option {
	return func(g *Gateway) {
		g.budget = b
	}
}

// WithMetrics attaches a Prometheus Metrics registry to the Gateway.
func WithMetrics(m *metrics.Metrics) Option {
	return func(g *Gateway) {
		g.metrics = m
	}
}

// WithFinOps attaches the asynchronous FinOps metering worker and pricing registry.
func WithFinOps(ledger *finops.LedgerWorker, pricing *finops.PricingRegistry) Option {
	return func(g *Gateway) {
		g.ledger = ledger
		if pricing != nil {
			g.pricing = pricing
		}
	}
}

// Gateway is the core OmniGate HTTP reverse-proxy handler.
type Gateway struct {
	cfg        *config.Config
	transport  *http.Transport
	router     *router.Router
	limiter    *ratelimit.Limiter
	cache      *cache.Manager
	guardrails *guardrails.Engine
	budget     *guardrails.BudgetGuard
	metrics    *metrics.Metrics
	ledger     *finops.LedgerWorker
	pricing    *finops.PricingRegistry
	tenantList []config.TenantConfig
}

// New constructs a Gateway with its shared tuned *http.Transport, provider adapters,
// and TTFT-aware failover router.
func New(cfg *config.Config, opts ...Option) (*Gateway, error) {
	if cfg == nil {
		return nil, errors.New("nil gateway config")
	}

	transport := provider.NewTransport(cfg.Transport)
	client := provider.NewHTTPClient(transport)

	providers := make(map[string]provider.Provider, len(cfg.Providers))
	for name, pCfg := range cfg.Providers {
		p, err := provider.NewFromConfig(name, pCfg, client)
		if err != nil {
			transport.CloseIdleConnections()
			return nil, err
		}
		providers[name] = p
	}

	rtr, err := router.New(cfg, providers, nil)
	if err != nil {
		transport.CloseIdleConnections()
		return nil, err
	}

	return NewWithRouter(cfg, transport, rtr, opts...)
}

// NewWithRouter constructs a Gateway using a pre-wired *router.Router and shared *http.Transport.
func NewWithRouter(cfg *config.Config, transport *http.Transport, rtr *router.Router, opts ...Option) (*Gateway, error) {
	if cfg == nil {
		return nil, errors.New("nil gateway config")
	}
	if rtr == nil {
		return nil, errors.New("nil router")
	}

	tenants := make([]config.TenantConfig, len(cfg.Tenants))
	copy(tenants, cfg.Tenants)

	gw := &Gateway{
		cfg:        cfg,
		transport:  transport,
		router:     rtr,
		pricing:    finops.DefaultPricingRegistry(),
		tenantList: tenants,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(gw)
		}
	}

	// Hook rate-limit 429 rejections into Prometheus + async FinOps ledger.
	if gw.limiter != nil {
		gw.limiter.SetOnReject(func(ev ratelimit.RejectionEvent) {
			if gw.metrics != nil {
				gw.metrics.RecordRateLimitRejection(ev.TenantID, ev.LimitType)
				gw.metrics.RecordRequest(ev.TenantID, ev.Feature, "none", ev.ModelAlias, http.StatusTooManyRequests, cache.StatusBypass)
			}
			if gw.ledger != nil {
				gw.ledger.Record(finops.UsageEvent{
					Timestamp:   time.Now().UTC(),
					TenantID:    ev.TenantID,
					Feature:     ev.Feature,
					ModelAlias:  ev.ModelAlias,
					Provider:    "none",
					CacheStatus: cache.StatusBypass,
					StatusCode:  http.StatusTooManyRequests,
				})
			}
		})
	}

	if gw.metrics != nil {
		gw.metrics.SyncCircuitBreakers(gw.router.Snapshots())
	}

	return gw, nil
}

// Close gracefully drains async cache & FinOps workers and closes idle upstream connections.
func (g *Gateway) Close() {
	if g.cache != nil {
		g.cache.Close()
	}
	if g.ledger != nil {
		flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = g.ledger.Close(flushCtx)
		cancel()
	}
	if g.transport != nil {
		g.transport.CloseIdleConnections()
	}
}

// Transport exposes the shared tuned *http.Transport for inspection/testing.
func (g *Gateway) Transport() *http.Transport {
	return g.transport
}

// Router exposes the failover router for circuit breaker inspection and metrics.
func (g *Gateway) Router() *router.Router {
	return g.router
}

// Handler returns the HTTP mux exposing health, telemetry, FinOps, and OpenAI endpoints.
func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", g.handleHealthz)
	mux.HandleFunc("GET /admin/circuits", g.requireAdmin(g.handleCircuits))
	mux.HandleFunc("GET /admin/circuit-breakers", g.requireAdmin(g.handleCircuits))
	mux.HandleFunc("GET /admin/finops/summary", g.requireAdmin(g.handleFinOpsSummary))
	if g.metrics != nil {
		mux.HandleFunc("GET /metrics", g.handleMetrics)
	}

	var chatHandler http.Handler = http.HandlerFunc(g.handleChatCompletions)
	if g.limiter != nil {
		chatHandler = g.limiter.Middleware(g.authenticate)(chatHandler)
	}
	mux.Handle("POST /v1/chat/completions", chatHandler)
	return mux
}

func (g *Gateway) requireAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		adminKey := strings.TrimSpace(g.cfg.Security.AdminAPIKey)
		if adminKey == "" {
			next(w, r)
			return
		}
		provided := extractAdminKey(r)
		if !constantTimeEqual(provided, adminKey) {
			writeOpenAIError(w, http.StatusUnauthorized, "invalid or missing admin API key", "authentication_error", "invalid_admin_key")
			return
		}
		next(w, r)
	}
}

func (g *Gateway) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"service": "omnigate",
	})
}

func (g *Gateway) handleCircuits(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, g.router.Snapshots())
}

func (g *Gateway) handleFinOpsSummary(w http.ResponseWriter, r *http.Request) {
	window := 24 * time.Hour
	if raw := strings.TrimSpace(r.URL.Query().Get("window")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			writeOpenAIError(w, http.StatusBadRequest, "invalid window duration (e.g. 1h, 24h)", "invalid_request_error", "invalid_window")
			return
		}
		window = parsed
	}
	if g.ledger == nil {
		writeJSON(w, http.StatusOK, &finops.FinOpsSummary{
			Window:         window.String(),
			PricingVersion: finops.DefaultPricingVersion,
			ByTenant:       []finops.SpendBreakdown{},
			ByFeature:      []finops.SpendBreakdown{},
			ByProvider:     []finops.SpendBreakdown{},
		})
		return
	}
	summary, err := g.ledger.Summary(r.Context(), window)
	if err != nil {
		writeOpenAIError(w, http.StatusInternalServerError, "finops summary unavailable: "+err.Error(), "server_error", "finops_error")
		return
	}
	writeJSON(w, http.StatusOK, summary)
}

func (g *Gateway) handleMetrics(w http.ResponseWriter, r *http.Request) {
	g.metrics.SyncCircuitBreakers(g.router.Snapshots())
	g.metrics.Handler().ServeHTTP(w, r)
}

// authenticate validates tenant API keys using constant-time byte comparisons to avoid timing leaks.
func (g *Gateway) authenticate(r *http.Request) (config.TenantConfig, bool) {
	if len(g.tenantList) == 0 {
		return config.TenantConfig{ID: "default", Tier: "pro"}, true
	}
	key := extractAPIKey(r)
	if key == "" {
		return config.TenantConfig{}, false
	}
	var matched config.TenantConfig
	found := false
	for _, t := range g.tenantList {
		if constantTimeEqual(key, t.APIKey) {
			matched = t
			found = true
		}
	}
	return matched, found
}

func constantTimeEqual(a, b string) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	ha := sha256.Sum256([]byte(a))
	hb := sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(ha[:], hb[:]) == 1
}

func extractAPIKey(r *http.Request) string {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		return strings.TrimSpace(auth[7:])
	}
	if apiKey := strings.TrimSpace(r.Header.Get("X-API-Key")); apiKey != "" {
		return apiKey
	}
	return ""
}

func extractAdminKey(r *http.Request) string {
	if k := strings.TrimSpace(r.Header.Get("X-Admin-Key")); k != "" {
		return k
	}
	return extractAPIKey(r)
}

func extractFeature(r *http.Request) string {
	f := strings.TrimSpace(r.Header.Get("X-Feature"))
	if f == "" {
		return "default"
	}
	return f
}

func (g *Gateway) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	reqStart := time.Now()
	defer r.Body.Close()

	tenant, ok := g.authenticate(r)
	if !ok {
		writeOpenAIError(w, http.StatusUnauthorized, "invalid or missing API key", "authentication_error", "invalid_api_key")
		return
	}
	feature := extractFeature(r)

	body := io.LimitReader(r.Body, maxRequestBodyBytes)
	var req openai.ChatCompletionRequest
	if err := json.NewDecoder(body).Decode(&req); err != nil {
		g.reconcileTokens(r.Context(), 0)
		writeOpenAIError(w, http.StatusBadRequest, "invalid JSON request body: "+err.Error(), "invalid_request_error", "invalid_json")
		return
	}

	if strings.TrimSpace(req.Model) == "" {
		g.reconcileTokens(r.Context(), 0)
		writeOpenAIError(w, http.StatusBadRequest, "model is required", "invalid_request_error", "missing_model")
		return
	}
	if len(req.Messages) == 0 {
		g.reconcileTokens(r.Context(), 0)
		writeOpenAIError(w, http.StatusBadRequest, "messages must not be empty", "invalid_request_error", "missing_messages")
		return
	}

	// Tenant Model RBAC check (enforces TenantConfig.AllowedModels).
	if len(tenant.AllowedModels) > 0 && !slices.Contains(tenant.AllowedModels, req.Model) {
		g.reconcileTokens(r.Context(), 0)
		g.recordErrorTelemetry(tenant.ID, feature, req.Model, cache.StatusBypass, http.StatusForbidden, time.Since(reqStart))
		writeOpenAIError(w, http.StatusForbidden,
			fmt.Sprintf("tenant %q is not authorized to use model alias %q", tenant.ID, req.Model),
			"permission_error", "model_not_allowed")
		return
	}

	// Hard FinOps Daily USD Budget Cap Guard.
	if g.budget != nil && tenant.DailyBudgetUSD > 0 {
		bDec, err := g.budget.Check(r.Context(), tenant)
		if err != nil {
			g.reconcileTokens(r.Context(), 0)
			g.recordErrorTelemetry(tenant.ID, feature, req.Model, cache.StatusBypass, http.StatusServiceUnavailable, time.Since(reqStart))
			writeOpenAIError(w, http.StatusServiceUnavailable, "budget backend unavailable", "server_error", "budget_unavailable")
			return
		}
		if !bDec.FailedOpen {
			w.Header().Set("X-OmniGate-Budget-Remaining-USD", strconv.FormatFloat(bDec.RemainingUSD, 'f', 6, 64))
		}
		if !bDec.Allowed {
			g.reconcileTokens(r.Context(), 0)
			if g.metrics != nil {
				g.metrics.RecordBudgetAlert(tenant.ID, "hard_exceeded")
			}
			g.recordErrorTelemetry(tenant.ID, feature, req.Model, cache.StatusBypass, http.StatusPaymentRequired, time.Since(reqStart))
			writeOpenAIError(w, http.StatusPaymentRequired,
				fmt.Sprintf("tenant %q exceeded daily USD budget ($%.2f)", tenant.ID, bDec.LimitUSD),
				"budget_error", "budget_exceeded")
			return
		}
		if bDec.SoftAlert && g.metrics != nil {
			g.metrics.RecordBudgetAlert(tenant.ID, "soft_80pct")
		}
	}

	// Runtime Input Guardrails (request bounds, prompt injection, PII/Secret DLP, denylist).
	effectiveReq := &req
	var inGuard guardrails.EvalResult
	if g.guardrails != nil {
		effectiveReq, inGuard = g.guardrails.EvaluateInput(r.Context(), &req, tenant.MaxOutputTokens)
		g.recordGuardrailFindings(tenant.ID, inGuard)
		if inGuard.Blocked {
			g.reconcileTokens(r.Context(), 0)
			w.Header().Set("X-OmniGate-Guardrail", "BLOCKED")
			g.recordErrorTelemetry(tenant.ID, feature, req.Model, cache.StatusBypass, http.StatusBadRequest, time.Since(reqStart))
			writeOpenAIError(w, http.StatusBadRequest, inGuard.BlockReason, "guardrail_error", "guardrail_blocked")
			return
		}
		if inGuard.Redacted {
			w.Header().Set("X-OmniGate-Guardrail", "REDACTED")
		}
	}

	// Two-Tier Cache Lookup BEFORE hitting upstream providers (bypassed if input guardrails tainted the request).
	cacheRes := cache.LookupResult{Status: cache.StatusMiss}
	if inGuard.CacheTainted {
		cacheRes = cache.LookupResult{Status: cache.StatusBypass}
	} else if g.cache != nil {
		cacheRes = g.cache.Lookup(r.Context(), tenant.ID, effectiveReq, r.Header)
		if (cacheRes.Status == cache.StatusHitL1 || cacheRes.Status == cache.StatusHitL2) && cacheRes.Response != nil {
			// Cache hits spend 0 upstream LLM tokens -> refund reserved TPM quota.
			g.reconcileTokens(r.Context(), 0)

			var inTok, outTok int
			if cacheRes.Response.Usage != nil {
				inTok = cacheRes.Response.Usage.PromptTokens
				outTok = cacheRes.Response.Usage.CompletionTokens
			}
			savedProvider, savedModel := g.primaryTargetForPricing(effectiveReq.Model, cacheRes.Response.Model)
			savedUSD := g.pricing.CacheSavedUSD(savedProvider, savedModel, inTok, outTok)

			if effectiveReq.Stream {
				flusher, ok := w.(http.Flusher)
				if !ok {
					writeOpenAIError(w, http.StatusInternalServerError, "streaming unsupported by server response writer", "server_error", "streaming_unsupported")
					return
				}
				w.Header().Set("X-OmniGate-Proxy-Overhead-Ms", formatMs(time.Since(reqStart)))
				cache.WriteSSEReplay(r.Context(), w, flusher, cacheRes, tenant.ID)
			} else {
				cache.WriteCacheHeaders(w, cacheRes)
				w.Header().Set("X-OmniGate-Provider", "cache")
				if cacheRes.Response.Model != "" {
					w.Header().Set("X-OmniGate-Model", cacheRes.Response.Model)
				}
				w.Header().Set("X-OmniGate-Failover-Count", "0")
				w.Header().Set("X-OmniGate-TTFT-Ms", "0")
				w.Header().Set("X-OmniGate-Proxy-Overhead-Ms", formatMs(time.Since(reqStart)))
				if tenant.ID != "" {
					w.Header().Set("X-OmniGate-Tenant", tenant.ID)
				}
				writeJSON(w, http.StatusOK, cacheRes.Response)
			}

			totalLat := time.Since(reqStart)
			g.recordCacheHitTelemetry(tenant.ID, feature, effectiveReq.Model, savedModel, cacheRes.Status, inTok, outTok, savedUSD, totalLat)
			return
		}
	}

	if effectiveReq.Stream {
		g.handleStreamingCompletion(w, r, tenant, feature, effectiveReq, cacheRes, reqStart)
		return
	}
	g.handleNonStreamingCompletion(w, r, tenant, feature, effectiveReq, cacheRes, reqStart)
}

func (g *Gateway) handleNonStreamingCompletion(
	w http.ResponseWriter,
	r *http.Request,
	tenant config.TenantConfig,
	feature string,
	req *openai.ChatCompletionRequest,
	cacheRes cache.LookupResult,
	reqStart time.Time,
) {
	res, err := g.router.ChatCompletion(r.Context(), req)
	if err != nil {
		g.reconcileTokens(r.Context(), 0)
		status := g.writeUpstreamError(w, r.Context(), err)
		g.recordErrorTelemetry(tenant.ID, feature, req.Model, cacheRes.Status, status, time.Since(reqStart))
		return
	}

	// Runtime Output Guardrails (non-streaming).
	outTainted := false
	if g.guardrails != nil && g.guardrails.ShouldScanOutput() {
		var outGuard guardrails.EvalResult
		res.Response, outGuard = g.guardrails.EvaluateOutputResponse(r.Context(), res.Response)
		g.recordGuardrailFindings(tenant.ID, outGuard)
		outTainted = outGuard.CacheTainted
		if outGuard.Blocked {
			w.Header().Set("X-OmniGate-Guardrail", "BLOCKED")
		} else if outGuard.Redacted {
			w.Header().Set("X-OmniGate-Guardrail", "REDACTED")
		}
	}

	var inTok, outTok int
	if res.Response != nil && res.Response.Usage != nil {
		inTok = res.Response.Usage.PromptTokens
		outTok = res.Response.Usage.CompletionTokens
		g.reconcileTokens(r.Context(), res.Response.Usage.TotalTokens)
	}
	if g.cache != nil && cacheRes.Key.Eligible && !outTainted {
		g.cache.StoreAsync(cacheRes.Key, res.Response)
	}

	cache.WriteCacheHeaders(w, cacheRes)
	w.Header().Set("X-OmniGate-Provider", res.Provider)
	w.Header().Set("X-OmniGate-Model", res.Model)
	w.Header().Set("X-OmniGate-Failover-Count", strconv.Itoa(res.FailoverCount))
	w.Header().Set("X-OmniGate-TTFT-Ms", strconv.FormatInt(res.TTFT.Milliseconds(), 10))
	w.Header().Set("X-OmniGate-Proxy-Overhead-Ms", formatMs(time.Since(reqStart)-res.UpstreamDuration))
	if tenant.ID != "" {
		w.Header().Set("X-OmniGate-Tenant", tenant.ID)
	}
	writeJSON(w, http.StatusOK, res.Response)

	totalLat := time.Since(reqStart)
	overhead := totalLat - res.UpstreamDuration
	g.recordSuccessTelemetry(
		tenant, feature, req.Model, res.Provider, res.Model,
		cacheRes.Status, res.FailoverCount, res.Failovers,
		inTok, outTok, res.TTFT, overhead, totalLat,
	)
}

func (g *Gateway) handleStreamingCompletion(
	w http.ResponseWriter,
	r *http.Request,
	tenant config.TenantConfig,
	feature string,
	req *openai.ChatCompletionRequest,
	cacheRes cache.LookupResult,
	reqStart time.Time,
) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		g.reconcileTokens(r.Context(), 0)
		writeOpenAIError(w, http.StatusInternalServerError, "streaming unsupported by server response writer", "server_error", "streaming_unsupported")
		return
	}

	ctx := r.Context()
	// Pre-first-byte buffering happens inside router.ChatCompletionStream:
	// 200 OK headers are NOT written until the winning provider has emitted token #1.
	res, err := g.router.ChatCompletionStream(ctx, req)
	if err != nil {
		g.reconcileTokens(ctx, 0)
		status := g.writeUpstreamError(w, ctx, err)
		g.recordErrorTelemetry(tenant.ID, feature, req.Model, cacheRes.Status, status, time.Since(reqStart))
		return
	}

	scanOutput := g.guardrails != nil && g.guardrails.ShouldScanOutput()
	var (
		streamFilters map[int]*guardrails.StreamFilter
		filterOrder   []int
	)
	if scanOutput {
		streamFilters = make(map[int]*guardrails.StreamFilter, 1)
	}
	getStreamFilter := func(choiceIdx int) *guardrails.StreamFilter {
		sf, exists := streamFilters[choiceIdx]
		if !exists {
			sf = g.guardrails.NewStreamFilter()
			streamFilters[choiceIdx] = sf
			filterOrder = append(filterOrder, choiceIdx)
		}
		return sf
	}

	upstreamWait := res.UpstreamDuration
	streamCompleted := false
	streamBlocked := false
	streamFailed := false
	defer func() {
		var inTok, outTok int
		if usage := res.Stream.Usage(); usage != nil {
			inTok = usage.PromptTokens
			outTok = usage.CompletionTokens
			g.reconcileTokens(ctx, usage.TotalTokens)
		} else {
			g.reconcileTokens(ctx, 0)
		}
		_ = res.Stream.Close()

		for _, idx := range filterOrder {
			g.recordGuardrailFindings(tenant.ID, streamFilters[idx].Result())
		}

		totalLat := time.Since(reqStart)
		if streamFailed {
			g.recordErrorTelemetry(tenant.ID, feature, req.Model, cacheRes.Status, http.StatusBadGateway, totalLat)
			return
		}
		if !streamCompleted && !streamBlocked && ctx.Err() != nil {
			return
		}
		overhead := totalLat - upstreamWait
		g.recordSuccessTelemetry(
			tenant, feature, req.Model, res.Provider, res.Model,
			cacheRes.Status, res.FailoverCount, res.Failovers,
			inTok, outTok, res.TTFT, overhead, totalLat,
		)
	}()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	cache.WriteCacheHeaders(w, cacheRes)
	w.Header().Set("X-OmniGate-Provider", res.Provider)
	w.Header().Set("X-OmniGate-Model", res.Model)
	w.Header().Set("X-OmniGate-Failover-Count", strconv.Itoa(res.FailoverCount))
	w.Header().Set("X-OmniGate-TTFT-Ms", strconv.FormatInt(res.TTFT.Milliseconds(), 10))
	w.Header().Set("X-OmniGate-Proxy-Overhead-Ms", formatMs(time.Since(reqStart)-res.UpstreamDuration))
	if tenant.ID != "" {
		w.Header().Set("X-OmniGate-Tenant", tenant.ID)
	}
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	// Lightweight non-blocking accumulator for async cache write-back after stream EOF.
	shouldAccumulate := g.cache != nil && cacheRes.Key.Eligible
	var (
		accID        string
		accModel     string
		accCreated   int64
		accFinish    string
		accToolCalls bool
		accContent   strings.Builder
	)

	writeSSEChunk := func(ch *openai.ChatCompletionChunk) bool {
		payload, err := json.Marshal(ch)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}

	writeContentFilterStop := func(choiceIdx int) {
		model := accModel
		if model == "" {
			model = res.Model
		}
		stopChunk := &openai.ChatCompletionChunk{
			ID:      accID,
			Object:  "chat.completion.chunk",
			Created: accCreated,
			Model:   model,
			Choices: []openai.ChunkChoice{
				{
					Index:        choiceIdx,
					Delta:        openai.Delta{},
					FinishReason: openai.StringPtr("content_filter"),
				},
			},
		}
		_ = writeSSEChunk(stopChunk)
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
		flusher.Flush()
	}

	for {
		if ctx.Err() != nil {
			return
		}

		recvStart := time.Now()
		chunk, err := res.Stream.Recv()
		upstreamWait += time.Since(recvStart)
		if err != nil {
			if errors.Is(err, io.EOF) {
				outTainted := false
				for _, idx := range filterOrder {
					sf := streamFilters[idx]
					tail, blocked := sf.Flush(ctx)
					if blocked {
						streamBlocked = true
						writeContentFilterStop(idx)
						return
					}
					if sf.Result().CacheTainted {
						outTainted = true
					}
					if tail != "" {
						t := tail
						tailChunk := &openai.ChatCompletionChunk{
							ID:      accID,
							Object:  "chat.completion.chunk",
							Created: accCreated,
							Model:   accModel,
							Choices: []openai.ChunkChoice{
								{Index: idx, Delta: openai.Delta{Content: &t}},
							},
						}
						if !writeSSEChunk(tailChunk) {
							return
						}
						if shouldAccumulate && idx == 0 {
							accContent.WriteString(tail)
						}
					}
				}

				_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
				flusher.Flush()
				streamCompleted = true

				if shouldAccumulate && !outTainted && !accToolCalls && accContent.Len() > 0 && len(filterOrder) <= 1 {
					if accModel == "" {
						accModel = res.Model
					}
					if accFinish == "" {
						accFinish = "stop"
					}
					assembled := &openai.ChatCompletionResponse{
						ID:      accID,
						Object:  "chat.completion",
						Created: accCreated,
						Model:   accModel,
						Choices: []openai.Choice{
							{
								Index: 0,
								Message: openai.Message{
									Role:    "assistant",
									Content: openai.StringContent(accContent.String()),
								},
								FinishReason: openai.StringPtr(accFinish),
							},
						},
						Usage: res.Stream.Usage(),
					}
					g.cache.StoreAsync(cacheRes.Key, assembled)
				}
				return
			}
			if ctx.Err() != nil {
				return
			}
			streamFailed = true
			errPayload, _ := json.Marshal(openai.NewErrorResponse(err.Error(), "upstream_error", "stream_error"))
			_, _ = fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", errPayload)
			flusher.Flush()
			return
		}

		if accID == "" && chunk.ID != "" {
			accID = chunk.ID
		}
		if accModel == "" && chunk.Model != "" {
			accModel = chunk.Model
		}
		if accCreated == 0 && chunk.Created != 0 {
			accCreated = chunk.Created
		}

		// Sliding-window SSE output guardrail scanning before flushing downstream.
		if scanOutput && len(chunk.Choices) > 0 {
			hasPayload := chunk.Usage != nil || len(chunk.Extra) > 0
			anyBufferedContent := false
			for i := range chunk.Choices {
				ch := &chunk.Choices[i]
				sf := getStreamFilter(ch.Index)
				if len(ch.Delta.ToolCalls) > 0 {
					accToolCalls = true
				}

				// 1. Always process Delta.Content before FinishReason so combined content+finish chunks are scanned.
				var emitted string
				hadContent := ch.Delta.Content != nil && *ch.Delta.Content != ""
				if hadContent {
					var blocked bool
					emitted, blocked = sf.Push(ctx, *ch.Delta.Content)
					if blocked {
						streamBlocked = true
						writeContentFilterStop(ch.Index)
						return
					}
				}

				// 2. If FinishReason is present, flush remaining lookahead tail for this choice.
				if ch.FinishReason != nil && *ch.FinishReason != "" {
					tail, blocked := sf.Flush(ctx)
					if blocked {
						streamBlocked = true
						writeContentFilterStop(ch.Index)
						return
					}
					combined := emitted + tail
					if combined != "" {
						c := combined
						ch.Delta.Content = &c
						if shouldAccumulate && ch.Index == 0 {
							accContent.WriteString(combined)
						}
					} else if hadContent {
						ch.Delta.Content = nil
					}
					if ch.Index == 0 {
						accFinish = *ch.FinishReason
						if accFinish == "tool_calls" || accFinish == "function_call" || accFinish == "content_filter" {
							accToolCalls = true
						}
					}
					hasPayload = true
					continue
				}

				if hadContent {
					if emitted != "" {
						e := emitted
						ch.Delta.Content = &e
						if shouldAccumulate && ch.Index == 0 {
							accContent.WriteString(emitted)
						}
						hasPayload = true
					} else {
						// Clear only Delta.Content while preserving Role/ToolCalls/Extra/Logprobs/Usage on the chunk.
						anyBufferedContent = true
						ch.Delta.Content = nil
					}
				}
				if ch.Delta.Role != "" || len(ch.Delta.ToolCalls) > 0 || len(ch.Delta.Extra) > 0 || len(ch.Logprobs) > 0 || len(ch.Extra) > 0 {
					hasPayload = true
				}
			}
			if anyBufferedContent && !hasPayload {
				continue
			}
		} else if shouldAccumulate {
			for _, ch := range chunk.Choices {
				if len(ch.Delta.ToolCalls) > 0 {
					accToolCalls = true
				}
				if ch.Delta.Content != nil && ch.Index == 0 {
					accContent.WriteString(*ch.Delta.Content)
				}
				if ch.FinishReason != nil && *ch.FinishReason != "" && ch.Index == 0 {
					accFinish = *ch.FinishReason
					if accFinish == "tool_calls" || accFinish == "function_call" || accFinish == "content_filter" {
						accToolCalls = true
					}
				}
			}
		}

		if !writeSSEChunk(chunk) {
			return
		}
	}
}

func (g *Gateway) recordGuardrailFindings(tenantID string, res guardrails.EvalResult) {
	if g.metrics == nil || len(res.Findings) == 0 {
		return
	}
	for _, f := range res.Findings {
		g.metrics.RecordGuardrailTrigger(tenantID, string(f.Direction), f.Rule, string(f.Action))
	}
}

func (g *Gateway) primaryTargetForPricing(modelAlias, fallbackModel string) (string, string) {
	if route, ok := g.cfg.Models[modelAlias]; ok && len(route.Targets) > 0 {
		target := route.Targets[0]
		if fallbackModel != "" {
			return target.Provider, fallbackModel
		}
		return target.Provider, target.Model
	}
	return "openai", fallbackModel
}

func (g *Gateway) recordCacheHitTelemetry(
	tenantID, feature, modelAlias, actualModel, cacheStatus string,
	inputTokens, outputTokens int,
	savedUSD float64,
	totalLat time.Duration,
) {
	if g.metrics != nil {
		g.metrics.RecordRequest(tenantID, feature, "cache", modelAlias, http.StatusOK, cacheStatus)
		g.metrics.ObserveProxyOverhead(totalLat)
		g.metrics.RecordCacheSavingsUSD(tenantID, cacheStatus, savedUSD)
	}
	if g.ledger != nil {
		g.ledger.Record(finops.UsageEvent{
			Timestamp:      time.Now().UTC(),
			TenantID:       tenantID,
			Feature:        feature,
			ModelAlias:     modelAlias,
			Provider:       "cache",
			ActualModel:    actualModel,
			InputTokens:    inputTokens,
			OutputTokens:   outputTokens,
			CostUSD:        0,
			CacheSavedUSD:  savedUSD,
			CacheStatus:    cacheStatus,
			FailoverCount:  0,
			TTFTMs:         0,
			TotalLatencyMs: totalLat.Milliseconds(),
			StatusCode:     http.StatusOK,
		})
	}
}

func (g *Gateway) recordSuccessTelemetry(
	tenant config.TenantConfig,
	feature, modelAlias, provName, actualModel, cacheStatus string,
	failoverCount int,
	failovers []router.FailoverEvent,
	inputTokens, outputTokens int,
	ttft, overhead, totalLat time.Duration,
) {
	costUSD := g.pricing.CostUSD(provName, actualModel, inputTokens, outputTokens)

	if g.budget != nil && tenant.DailyBudgetUSD > 0 && costUSD > 0 {
		bCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, _ = g.budget.RecordSpend(bCtx, tenant, costUSD)
		cancel()
	}

	if g.metrics != nil {
		g.metrics.RecordRequest(tenant.ID, feature, provName, modelAlias, http.StatusOK, cacheStatus)
		g.metrics.ObserveProxyOverhead(overhead)
		g.metrics.ObserveTTFT(provName, actualModel, ttft)
		g.metrics.RecordTokens(tenant.ID, feature, provName, inputTokens, outputTokens)
		g.metrics.RecordCostUSD(tenant.ID, feature, provName, costUSD)
		for _, f := range failovers {
			g.metrics.RecordFailover(f.FromProvider, f.ToProvider, f.Reason)
		}
		g.metrics.SyncCircuitBreakers(g.router.Snapshots())
	}
	if g.ledger != nil {
		g.ledger.Record(finops.UsageEvent{
			Timestamp:      time.Now().UTC(),
			TenantID:       tenant.ID,
			Feature:        feature,
			ModelAlias:     modelAlias,
			Provider:       provName,
			ActualModel:    actualModel,
			InputTokens:    inputTokens,
			OutputTokens:   outputTokens,
			CostUSD:        costUSD,
			CacheSavedUSD:  0,
			CacheStatus:    cacheStatus,
			FailoverCount:  failoverCount,
			TTFTMs:         ttft.Milliseconds(),
			TotalLatencyMs: totalLat.Milliseconds(),
			StatusCode:     http.StatusOK,
		})
	}
}

func (g *Gateway) recordErrorTelemetry(
	tenantID, feature, modelAlias, cacheStatus string,
	statusCode int,
	totalLat time.Duration,
) {
	if statusCode <= 0 {
		return
	}
	if g.metrics != nil {
		g.metrics.RecordRequest(tenantID, feature, "none", modelAlias, statusCode, cacheStatus)
		g.metrics.SyncCircuitBreakers(g.router.Snapshots())
	}
	if g.ledger != nil {
		g.ledger.Record(finops.UsageEvent{
			Timestamp:      time.Now().UTC(),
			TenantID:       tenantID,
			Feature:        feature,
			ModelAlias:     modelAlias,
			Provider:       "none",
			CacheStatus:    cacheStatus,
			TotalLatencyMs: totalLat.Milliseconds(),
			StatusCode:     statusCode,
		})
	}
}

func (g *Gateway) reconcileTokens(reqCtx context.Context, actualTokens int) {
	if g.limiter == nil {
		return
	}
	info, ok := ratelimit.FromContext(reqCtx)
	if !ok || info.Decision.FailedOpen || info.Tenant.TPMLimit <= 0 {
		return
	}
	recCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _ = g.limiter.Reconcile(recCtx, info.Tenant, info.EstimatedTokens, actualTokens)
}

func (g *Gateway) writeUpstreamError(w http.ResponseWriter, ctx context.Context, err error) int {
	if ctx.Err() != nil {
		return 0
	}
	if errors.Is(err, router.ErrUnknownModel) {
		writeOpenAIError(w, http.StatusNotFound, err.Error(), "invalid_request_error", "model_not_found")
		return http.StatusNotFound
	}
	if errors.Is(err, router.ErrTTFTTimeout) {
		writeOpenAIError(w, http.StatusGatewayTimeout, err.Error(), "upstream_error", "ttft_timeout")
		return http.StatusGatewayTimeout
	}
	if errors.Is(err, router.ErrNoProvidersAvailable) {
		writeOpenAIError(w, http.StatusServiceUnavailable, err.Error(), "upstream_error", "providers_unavailable")
		return http.StatusServiceUnavailable
	}
	var upErr *provider.UpstreamError
	if errors.As(err, &upErr) {
		if upErr.RetryAfter > 0 {
			secs := max(int(upErr.RetryAfter.Seconds()), 1)
			w.Header().Set("Retry-After", strconv.Itoa(secs))
		}
		status := upErr.StatusCode
		if status < 400 || status > 599 {
			status = http.StatusBadGateway
		}
		writeOpenAIError(w, status, upErr.Message, "upstream_error", strconv.Itoa(status))
		return status
	}
	writeOpenAIError(w, http.StatusBadGateway, err.Error(), "upstream_error", "bad_gateway")
	return http.StatusBadGateway
}

func formatMs(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	return strconv.FormatFloat(float64(d.Microseconds())/1000.0, 'f', 3, 64)
}

func writeOpenAIError(w http.ResponseWriter, status int, msg, errType, code string) {
	writeJSON(w, status, openai.NewErrorResponse(msg, errType, code))
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
