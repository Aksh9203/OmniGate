package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Aksh9203/omnigate/internal/cache"
	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/finops"
	"github.com/Aksh9203/omnigate/internal/metrics"
	"github.com/Aksh9203/omnigate/internal/openai"
	"github.com/Aksh9203/omnigate/internal/provider"
	"github.com/Aksh9203/omnigate/internal/ratelimit"
	"github.com/Aksh9203/omnigate/internal/router"
)

const maxRequestBodyBytes = 10 << 20 // 10 MiB

// Option configures optional Gateway subsystems (rate limiter, cache, telemetry, FinOps).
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
	cfg       *config.Config
	transport *http.Transport
	router    *router.Router
	limiter   *ratelimit.Limiter
	cache     *cache.Manager
	metrics   *metrics.Metrics
	ledger    *finops.LedgerWorker
	pricing   *finops.PricingRegistry
	tenants   map[string]config.TenantConfig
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

	tenants := make(map[string]config.TenantConfig, len(cfg.Tenants))
	for _, t := range cfg.Tenants {
		tenants[t.APIKey] = t
	}

	gw := &Gateway{
		cfg:       cfg,
		transport: transport,
		router:    rtr,
		pricing:   finops.DefaultPricingRegistry(),
		tenants:   tenants,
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
	mux.HandleFunc("GET /admin/circuits", g.handleCircuits)
	mux.HandleFunc("GET /admin/circuit-breakers", g.handleCircuits)
	mux.HandleFunc("GET /admin/finops/summary", g.handleFinOpsSummary)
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

func (g *Gateway) authenticate(r *http.Request) (config.TenantConfig, bool) {
	if len(g.tenants) == 0 {
		return config.TenantConfig{ID: "default", Tier: "pro"}, true
	}
	key := extractAPIKey(r)
	if key == "" {
		return config.TenantConfig{}, false
	}
	t, ok := g.tenants[key]
	return t, ok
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
		writeOpenAIError(w, http.StatusBadRequest, "invalid JSON request body: "+err.Error(), "invalid_request_error", "invalid_json")
		return
	}

	if strings.TrimSpace(req.Model) == "" {
		writeOpenAIError(w, http.StatusBadRequest, "model is required", "invalid_request_error", "missing_model")
		return
	}
	if len(req.Messages) == 0 {
		writeOpenAIError(w, http.StatusBadRequest, "messages must not be empty", "invalid_request_error", "missing_messages")
		return
	}

	// Two-Tier Cache Lookup BEFORE hitting upstream providers.
	cacheRes := cache.LookupResult{Status: cache.StatusMiss}
	if g.cache != nil {
		cacheRes = g.cache.Lookup(r.Context(), tenant.ID, &req, r.Header)
		if (cacheRes.Status == cache.StatusHitL1 || cacheRes.Status == cache.StatusHitL2) && cacheRes.Response != nil {
			// Cache hits spend 0 upstream LLM tokens -> refund reserved TPM quota.
			g.reconcileTokens(r.Context(), 0)

			var inTok, outTok int
			if cacheRes.Response.Usage != nil {
				inTok = cacheRes.Response.Usage.PromptTokens
				outTok = cacheRes.Response.Usage.CompletionTokens
			}
			savedProvider, savedModel := g.primaryTargetForPricing(req.Model, cacheRes.Response.Model)
			savedUSD := g.pricing.CacheSavedUSD(savedProvider, savedModel, inTok, outTok)

			if req.Stream {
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
			g.recordCacheHitTelemetry(tenant.ID, feature, req.Model, savedModel, cacheRes.Status, inTok, outTok, savedUSD, totalLat)
			return
		}
	}

	if req.Stream {
		g.handleStreamingCompletion(w, r, tenant, feature, &req, cacheRes, reqStart)
		return
	}
	g.handleNonStreamingCompletion(w, r, tenant, feature, &req, cacheRes, reqStart)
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

	var inTok, outTok int
	if res.Response != nil && res.Response.Usage != nil {
		inTok = res.Response.Usage.PromptTokens
		outTok = res.Response.Usage.CompletionTokens
		g.reconcileTokens(r.Context(), res.Response.Usage.TotalTokens)
	}
	if g.cache != nil && cacheRes.Key.Eligible {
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
		tenant.ID, feature, req.Model, res.Provider, res.Model,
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

	upstreamWait := res.UpstreamDuration
	defer func() {
		var inTok, outTok int
		if usage := res.Stream.Usage(); usage != nil {
			inTok = usage.PromptTokens
			outTok = usage.CompletionTokens
			g.reconcileTokens(ctx, usage.TotalTokens)
		}
		_ = res.Stream.Close()

		totalLat := time.Since(reqStart)
		overhead := totalLat - upstreamWait
		g.recordSuccessTelemetry(
			tenant.ID, feature, req.Model, res.Provider, res.Model,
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

	for {
		if ctx.Err() != nil {
			return
		}

		recvStart := time.Now()
		chunk, err := res.Stream.Recv()
		upstreamWait += time.Since(recvStart)
		if err != nil {
			if errors.Is(err, io.EOF) {
				_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
				flusher.Flush()

				if shouldAccumulate && !accToolCalls && accContent.Len() > 0 {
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
			errPayload, _ := json.Marshal(openai.NewErrorResponse(err.Error(), "upstream_error", "stream_error"))
			_, _ = fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", errPayload)
			flusher.Flush()
			return
		}

		if shouldAccumulate {
			if accID == "" && chunk.ID != "" {
				accID = chunk.ID
			}
			if accModel == "" && chunk.Model != "" {
				accModel = chunk.Model
			}
			if accCreated == 0 && chunk.Created != 0 {
				accCreated = chunk.Created
			}
			for _, ch := range chunk.Choices {
				if len(ch.Delta.ToolCalls) > 0 {
					accToolCalls = true
				}
				if ch.Delta.Content != nil {
					accContent.WriteString(*ch.Delta.Content)
				}
				if ch.FinishReason != nil && *ch.FinishReason != "" {
					accFinish = *ch.FinishReason
					if accFinish == "tool_calls" || accFinish == "function_call" || accFinish == "content_filter" {
						accToolCalls = true
					}
				}
			}
		}

		payload, err := json.Marshal(chunk)
		if err != nil {
			return
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
			return
		}
		flusher.Flush()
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
	tenantID, feature, modelAlias, provName, actualModel, cacheStatus string,
	failoverCount int,
	failovers []router.FailoverEvent,
	inputTokens, outputTokens int,
	ttft, overhead, totalLat time.Duration,
) {
	costUSD := g.pricing.CostUSD(provName, actualModel, inputTokens, outputTokens)

	if g.metrics != nil {
		g.metrics.RecordRequest(tenantID, feature, provName, modelAlias, http.StatusOK, cacheStatus)
		g.metrics.ObserveProxyOverhead(overhead)
		g.metrics.ObserveTTFT(provName, actualModel, ttft)
		g.metrics.RecordTokens(tenantID, feature, provName, inputTokens, outputTokens)
		g.metrics.RecordCostUSD(tenantID, feature, provName, costUSD)
		for _, f := range failovers {
			g.metrics.RecordFailover(f.FromProvider, f.ToProvider, f.Reason)
		}
		g.metrics.SyncCircuitBreakers(g.router.Snapshots())
	}
	if g.ledger != nil {
		g.ledger.Record(finops.UsageEvent{
			Timestamp:      time.Now().UTC(),
			TenantID:       tenantID,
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
