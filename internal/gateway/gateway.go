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

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/openai"
	"github.com/Aksh9203/omnigate/internal/provider"
)

const maxRequestBodyBytes = 10 << 20 // 10 MiB

// Gateway is the core OmniGate HTTP reverse-proxy handler.
type Gateway struct {
	cfg       *config.Config
	transport *http.Transport
	client    *http.Client
	providers map[string]provider.Provider
	tenants   map[string]config.TenantConfig
}

// New constructs a Gateway backed by a single shared, tuned *http.Transport.
func New(cfg *config.Config) (*Gateway, error) {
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

	tenants := make(map[string]config.TenantConfig, len(cfg.Tenants))
	for _, t := range cfg.Tenants {
		tenants[t.APIKey] = t
	}

	return &Gateway{
		cfg:       cfg,
		transport: transport,
		client:    client,
		providers: providers,
		tenants:   tenants,
	}, nil
}

// Close closes idle upstream connections held by the shared transport.
func (g *Gateway) Close() {
	if g.transport != nil {
		g.transport.CloseIdleConnections()
	}
}

// Transport exposes the shared tuned *http.Transport for inspection/testing.
func (g *Gateway) Transport() *http.Transport {
	return g.transport
}

// Handler returns the HTTP mux exposing /healthz and /v1/chat/completions.
func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", g.handleHealthz)
	mux.HandleFunc("POST /v1/chat/completions", g.handleChatCompletions)
	return mux
}

func (g *Gateway) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"service": "omnigate",
	})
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

	route, exists := g.cfg.Models[req.Model]
	if !exists || len(route.Targets) == 0 {
		writeOpenAIError(w, http.StatusNotFound, fmt.Sprintf("unknown model alias %q", req.Model), "invalid_request_error", "model_not_found")
		return
	}

	target := route.Targets[0]
	prov, exists := g.providers[target.Provider]
	if !exists {
		writeOpenAIError(w, http.StatusInternalServerError, fmt.Sprintf("provider %q not initialized", target.Provider), "server_error", "provider_unavailable")
		return
	}

	upstreamReq := req.Clone()
	upstreamReq.Model = target.Model

	if req.Stream {
		g.handleStreamingCompletion(w, r, tenant, prov, target, upstreamReq)
		return
	}
	g.handleNonStreamingCompletion(w, r, tenant, prov, target, upstreamReq)
}

func (g *Gateway) handleNonStreamingCompletion(
	w http.ResponseWriter,
	r *http.Request,
	tenant config.TenantConfig,
	prov provider.Provider,
	target config.RouteTarget,
	upstreamReq *openai.ChatCompletionRequest,
) {
	resp, err := prov.ChatCompletion(r.Context(), upstreamReq)
	if err != nil {
		g.writeUpstreamError(w, r.Context(), err)
		return
	}

	w.Header().Set("X-OmniGate-Provider", prov.Name())
	w.Header().Set("X-OmniGate-Model", target.Model)
	if tenant.ID != "" {
		w.Header().Set("X-OmniGate-Tenant", tenant.ID)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (g *Gateway) handleStreamingCompletion(
	w http.ResponseWriter,
	r *http.Request,
	tenant config.TenantConfig,
	prov provider.Provider,
	target config.RouteTarget,
	upstreamReq *openai.ChatCompletionRequest,
) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeOpenAIError(w, http.StatusInternalServerError, "streaming unsupported by server response writer", "server_error", "streaming_unsupported")
		return
	}

	ctx := r.Context()
	stream, err := prov.ChatCompletionStream(ctx, upstreamReq)
	if err != nil {
		g.writeUpstreamError(w, ctx, err)
		return
	}
	defer stream.Close()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set("X-OmniGate-Provider", prov.Name())
	w.Header().Set("X-OmniGate-Model", target.Model)
	if tenant.ID != "" {
		w.Header().Set("X-OmniGate-Tenant", tenant.ID)
	}
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	for {
		if ctx.Err() != nil {
			return
		}

		chunk, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
				flusher.Flush()
				return
			}
			if ctx.Err() != nil {
				return
			}
			// Mid-stream upstream error: send an OpenAI-formatted SSE error frame and terminate cleanly.
			errPayload, _ := json.Marshal(openai.NewErrorResponse(err.Error(), "upstream_error", "stream_error"))
			_, _ = fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", errPayload)
			flusher.Flush()
			return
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

func (g *Gateway) writeUpstreamError(w http.ResponseWriter, ctx context.Context, err error) {
	if ctx.Err() != nil {
		// Client disconnected or canceled request.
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
