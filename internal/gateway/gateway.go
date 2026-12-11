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
	"github.com/Aksh9203/omnigate/internal/openai"
	"github.com/Aksh9203/omnigate/internal/provider"
	"github.com/Aksh9203/omnigate/internal/ratelimit"
	"github.com/Aksh9203/omnigate/internal/router"
)

const maxRequestBodyBytes = 10 << 20 // 10 MiB

// Option configures optional Gateway subsystems (rate limiter, cache, telemetry).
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

// Gateway is the core OmniGate HTTP reverse-proxy handler.
type Gateway struct {
	cfg       *config.Config
	transport *http.Transport
	router    *router.Router
	limiter   *ratelimit.Limiter
	cache     *cache.Manager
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
		tenants:   tenants,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(gw)
		}
	}
	return gw, nil
}

// Close gracefully drains async cache workers and closes idle upstream connections.
func (g *Gateway) Close() {
	if g.cache != nil {
		g.cache.Close()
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

// Handler returns the HTTP mux exposing /healthz, /admin/circuits, and /v1/chat/completions.
func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", g.handleHealthz)
	mux.HandleFunc("GET /admin/circuits", g.handleCircuits)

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

func (g *Gateway) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	tenant, ok := g.authenticate(r)
	if !ok {
		writeOpenAIError(w, http.StatusUnauthorized, "invalid or missing API key", "authentication_error", "invalid_api_key")
		return
	}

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
	var cacheRes cache.LookupResult
	if g.cache != nil {
		cacheRes = g.cache.Lookup(r.Context(), tenant.ID, &req, r.Header)
		if (cacheRes.Status == cache.StatusHitL1 || cacheRes.Status == cache.StatusHitL2) && cacheRes.Response != nil {
			// Cache hits spend 0 upstream LLM tokens -> refund reserved TPM quota.
			g.reconcileTokens(r.Context(), 0)
			if req.Stream {
				flusher, ok := w.(http.Flusher)
				if !ok {
					writeOpenAIError(w, http.StatusInternalServerError, "streaming unsupported by server response writer", "server_error", "streaming_unsupported")
					return
				}
				cache.WriteSSEReplay(r.Context(), w, flusher, cacheRes, tenant.ID)
				return
			}
			cache.WriteCacheHeaders(w, cacheRes)
			w.Header().Set("X-OmniGate-Provider", "cache")
			if cacheRes.Response.Model != "" {
				w.Header().Set("X-OmniGate-Model", cacheRes.Response.Model)
			}
			w.Header().Set("X-OmniGate-Failover-Count", "0")
			w.Header().Set("X-OmniGate-TTFT-Ms", "0")
			if tenant.ID != "" {
				w.Header().Set("X-OmniGate-Tenant", tenant.ID)
			}
			writeJSON(w, http.StatusOK, cacheRes.Response)
			return
		}
	}

	if req.Stream {
		g.handleStreamingCompletion(w, r, tenant, &req, cacheRes)
		return
	}
	g.handleNonStreamingCompletion(w, r, tenant, &req, cacheRes)
}

func (g *Gateway) handleNonStreamingCompletion(
	w http.ResponseWriter,
	r *http.Request,
	tenant config.TenantConfig,
	req *openai.ChatCompletionRequest,
	cacheRes cache.LookupResult,
) {
	res, err := g.router.ChatCompletion(r.Context(), req)
	if err != nil {
		g.reconcileTokens(r.Context(), 0)
		g.writeUpstreamError(w, r.Context(), err)
		return
	}

	if res.Response != nil && res.Response.Usage != nil {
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
	if tenant.ID != "" {
		w.Header().Set("X-OmniGate-Tenant", tenant.ID)
	}
	writeJSON(w, http.StatusOK, res.Response)
}

func (g *Gateway) handleStreamingCompletion(
	w http.ResponseWriter,
	r *http.Request,
	tenant config.TenantConfig,
	req *openai.ChatCompletionRequest,
	cacheRes cache.LookupResult,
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
		g.writeUpstreamError(w, ctx, err)
		return
	}
	defer func() {
		if usage := res.Stream.Usage(); usage != nil {
			g.reconcileTokens(ctx, usage.TotalTokens)
		}
		_ = res.Stream.Close()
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

		chunk, err := res.Stream.Recv()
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

func (g *Gateway) writeUpstreamError(w http.ResponseWriter, ctx context.Context, err error) {
	if ctx.Err() != nil {
		return
	}
	if errors.Is(err, router.ErrUnknownModel) {
		writeOpenAIError(w, http.StatusNotFound, err.Error(), "invalid_request_error", "model_not_found")
		return
	}
	if errors.Is(err, router.ErrTTFTTimeout) {
		writeOpenAIError(w, http.StatusGatewayTimeout, err.Error(), "upstream_error", "ttft_timeout")
		return
	}
	if errors.Is(err, router.ErrNoProvidersAvailable) {
		writeOpenAIError(w, http.StatusServiceUnavailable, err.Error(), "upstream_error", "providers_unavailable")
		return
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
		return
	}
	writeOpenAIError(w, http.StatusBadGateway, err.Error(), "upstream_error", "bad_gateway")
}

func writeOpenAIError(w http.ResponseWriter, status int, msg, errType, code string) {
	writeJSON(w, status, openai.NewErrorResponse(msg, errType, code))
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
