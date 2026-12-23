package router

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/openai"
	"github.com/Aksh9203/omnigate/internal/provider"
)

var (
	// ErrUnknownModel indicates the requested virtual model alias is not configured.
	ErrUnknownModel = errors.New("unknown model alias")
	// ErrNoProvidersAvailable indicates all providers in the failover chain failed or are unavailable.
	ErrNoProvidersAvailable = errors.New("no healthy upstream providers available")
	// ErrTTFTTimeout indicates an upstream provider failed to emit its first token within ttft_timeout.
	ErrTTFTTimeout = errors.New("upstream exceeded ttft timeout before first token")
)

// FailoverEvent records a single provider-to-provider failover transition for telemetry.
type FailoverEvent struct {
	FromProvider string
	ToProvider   string
	Reason       string
}

// CompletionResult holds the winning non-streaming response and routing telemetry.
type CompletionResult struct {
	Response         *openai.ChatCompletionResponse
	Provider         string
	Model            string
	FailoverCount    int
	Failovers        []FailoverEvent
	TTFT             time.Duration
	UpstreamDuration time.Duration
}

// StreamResult holds a pre-first-byte verified stream reader and routing telemetry.
// Callers MUST invoke Stream.Close() when finished.
type StreamResult struct {
	Stream           provider.StreamReader
	Provider         string
	Model            string
	FailoverCount    int
	Failovers        []FailoverEvent
	TTFT             time.Duration
	UpstreamDuration time.Duration
}

// Router dispatches requests across a virtual model alias's ordered provider chain with
// TTFT-aware circuit breaking and pre-first-byte automatic failover.
type Router struct {
	routes    map[string]config.ModelRoute
	providers map[string]provider.Provider
	breakers  map[string]*CircuitBreaker
	timeouts  map[string]time.Duration
	clock     Clock
}

// New constructs a Router with one sliding-window CircuitBreaker per configured provider.
func New(cfg *config.Config, providers map[string]provider.Provider, clock Clock) (*Router, error) {
	if cfg == nil {
		return nil, errors.New("nil config")
	}
	if clock == nil {
		clock = RealClock{}
	}

	breakers := make(map[string]*CircuitBreaker, len(providers))
	timeouts := make(map[string]time.Duration, len(cfg.Providers))
	for name, pCfg := range cfg.Providers {
		breakers[name] = NewCircuitBreaker(name, cfg.CircuitBreaker, clock)
		if pCfg.Timeout > 0 {
			timeouts[name] = pCfg.Timeout
		} else {
			timeouts[name] = 60 * time.Second
		}
	}
	for name := range providers {
		if _, ok := breakers[name]; !ok {
			breakers[name] = NewCircuitBreaker(name, cfg.CircuitBreaker, clock)
			timeouts[name] = 60 * time.Second
		}
	}

	routes := make(map[string]config.ModelRoute, len(cfg.Models))
	for alias, route := range cfg.Models {
		targets := make([]config.RouteTarget, len(route.Targets))
		copy(targets, route.Targets)
		routes[alias] = config.ModelRoute{Targets: targets}
	}

	return &Router{
		routes:    routes,
		providers: providers,
		breakers:  breakers,
		timeouts:  timeouts,
		clock:     clock,
	}, nil
}

// Breaker returns the CircuitBreaker for a provider name, if registered.
func (r *Router) Breaker(providerName string) (*CircuitBreaker, bool) {
	cb, ok := r.breakers[providerName]
	return cb, ok
}

// Snapshots returns a deterministic, provider-name-sorted slice of read-only circuit snapshots.
func (r *Router) Snapshots() []CircuitSnapshot {
	names := make([]string, 0, len(r.breakers))
	for name := range r.breakers {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]CircuitSnapshot, 0, len(names))
	for _, name := range names {
		out = append(out, r.breakers[name].Snapshot())
	}
	return out
}

// ChatCompletion routes a non-streaming completion request across the model alias's failover chain.
func (r *Router) ChatCompletion(ctx context.Context, req *openai.ChatCompletionRequest) (*CompletionResult, error) {
	route, ok := r.routes[req.Model]
	if !ok || len(route.Targets) == 0 {
		return nil, fmt.Errorf("%w: %q", ErrUnknownModel, req.Model)
	}

	var (
		skipped         []config.RouteTarget
		attempted       int
		failoverCount   int
		failedAttempts  []FailoverEvent
		totalUpstream   time.Duration
		lastErr         error
	)

	for _, target := range route.Targets {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		prov, exists := r.providers[target.Provider]
		if !exists {
			continue
		}
		cb := r.breakers[target.Provider]
		allowed, isProbe := cb.Allow()
		if !allowed {
			skipped = append(skipped, target)
			continue
		}

		attempted++
		attemptStart := time.Now()
		res, retryable, err := r.attemptCompletion(ctx, prov, cb, target, req, isProbe, false)
		totalUpstream += time.Since(attemptStart)
		if err == nil {
			res.FailoverCount = failoverCount
			res.UpstreamDuration = totalUpstream
			if len(failedAttempts) > 0 {
				for i := range failedAttempts {
					failedAttempts[i].ToProvider = res.Provider
				}
				res.Failovers = failedAttempts
			}
			return res, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !retryable {
			return nil, err
		}
		failedAttempts = append(failedAttempts, FailoverEvent{
			FromProvider: prov.Name(),
			Reason:       classifyFailoverReason(err),
		})
		lastErr = err
		failoverCount++
	}

	// If every provider in the chain had an OPEN circuit, perform a single half-open style probe
	// on the least-recently-failed provider so traffic can recover cleanly.
	if attempted == 0 && len(skipped) > 0 {
		target := r.leastRecentlyFailed(skipped)
		if prov, exists := r.providers[target.Provider]; exists {
			cb := r.breakers[target.Provider]
			attemptStart := time.Now()
			res, _, err := r.attemptCompletion(ctx, prov, cb, target, req, true, true)
			if err == nil {
				res.FailoverCount = 0
				res.UpstreamDuration = time.Since(attemptStart)
				return res, nil
			}
			return nil, err
		}
	}

	if lastErr != nil {
		return nil, lastErr
	}
	return nil, ErrNoProvidersAvailable
}

func (r *Router) attemptCompletion(
	parentCtx context.Context,
	prov provider.Provider,
	cb *CircuitBreaker,
	target config.RouteTarget,
	req *openai.ChatCompletionRequest,
	isProbe bool,
	forcedProbe bool,
) (*CompletionResult, bool, error) {
	timeout := r.timeouts[target.Provider]
	attemptCtx := parentCtx
	var cancel context.CancelFunc
	if timeout > 0 {
		attemptCtx, cancel = context.WithTimeout(parentCtx, timeout)
		defer cancel()
	}

	upstreamReq := req.Clone()
	upstreamReq.Model = target.Model

	start := r.clock.Now()
	resp, err := prov.ChatCompletion(attemptCtx, upstreamReq)
	elapsed := r.clock.Now().Sub(start)

	if err != nil {
		if parentCtx.Err() != nil {
			if isProbe && !forcedProbe {
				cb.CancelProbe()
			}
			return nil, false, parentCtx.Err()
		}
		if isRetryableError(err) {
			cb.RecordFailure(elapsed, isProbe && !forcedProbe)
			return nil, true, err
		}
		if isProbe && !forcedProbe {
			cb.CancelProbe()
		}
		return nil, false, err
	}

	if forcedProbe {
		cb.RecordForcedProbeSuccess(elapsed)
	} else {
		cb.RecordSuccess(elapsed, isProbe)
	}
	return &CompletionResult{
		Response: resp,
		Provider: prov.Name(),
		Model:    target.Model,
		TTFT:     elapsed,
	}, false, nil
}

// ChatCompletionStream routes a streaming SSE completion across the failover chain using
// pre-first-byte buffering: it waits for the first valid content token within target.TTFTTimeout
// before returning to the caller, transparently failing over on 429/5xx, premature close, or TTFT timeout.
func (r *Router) ChatCompletionStream(ctx context.Context, req *openai.ChatCompletionRequest) (*StreamResult, error) {
	route, ok := r.routes[req.Model]
	if !ok || len(route.Targets) == 0 {
		return nil, fmt.Errorf("%w: %q", ErrUnknownModel, req.Model)
	}

	var (
		skipped         []config.RouteTarget
		attempted       int
		failoverCount   int
		failedAttempts  []FailoverEvent
		totalUpstream   time.Duration
		lastErr         error
	)

	for _, target := range route.Targets {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		prov, exists := r.providers[target.Provider]
		if !exists {
			continue
		}
		cb := r.breakers[target.Provider]
		allowed, isProbe := cb.Allow()
		if !allowed {
			skipped = append(skipped, target)
			continue
		}

		attempted++
		attemptStart := time.Now()
		res, retryable, err := r.attemptStream(ctx, prov, cb, target, req, isProbe, false)
		totalUpstream += time.Since(attemptStart)
		if err == nil {
			res.FailoverCount = failoverCount
			res.UpstreamDuration = totalUpstream
			if len(failedAttempts) > 0 {
				for i := range failedAttempts {
					failedAttempts[i].ToProvider = res.Provider
				}
				res.Failovers = failedAttempts
			}
			return res, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if !retryable {
			return nil, err
		}
		failedAttempts = append(failedAttempts, FailoverEvent{
			FromProvider: prov.Name(),
			Reason:       classifyFailoverReason(err),
		})
		lastErr = err
		failoverCount++
	}

	// All circuits OPEN: probe the least-recently-failed provider once.
	if attempted == 0 && len(skipped) > 0 {
		target := r.leastRecentlyFailed(skipped)
		if prov, exists := r.providers[target.Provider]; exists {
			cb := r.breakers[target.Provider]
			attemptStart := time.Now()
			res, _, err := r.attemptStream(ctx, prov, cb, target, req, true, true)
			if err == nil {
				res.FailoverCount = 0
				res.UpstreamDuration = time.Since(attemptStart)
				return res, nil
			}
			return nil, err
		}
	}

	if lastErr != nil {
		return nil, lastErr
	}
	return nil, ErrNoProvidersAvailable
}

func (r *Router) attemptStream(
	parentCtx context.Context,
	prov provider.Provider,
	cb *CircuitBreaker,
	target config.RouteTarget,
	req *openai.ChatCompletionRequest,
	isProbe bool,
	forcedProbe bool,
) (*StreamResult, bool, error) {
	attemptCtx, cancelAttempt := context.WithCancel(parentCtx)

	var (
		ttftMu       sync.Mutex
		gotFirstTok  bool
		ttftTimedOut bool
	)
	var ttftTimer *time.Timer
	if target.TTFTTimeout > 0 {
		ttftTimer = time.AfterFunc(target.TTFTTimeout, func() {
			ttftMu.Lock()
			if !gotFirstTok {
				ttftTimedOut = true
				ttftMu.Unlock()
				cancelAttempt()
				return
			}
			ttftMu.Unlock()
		})
	}

	stopTimer := func() {
		if ttftTimer != nil {
			ttftTimer.Stop()
		}
	}
	isTimedOut := func() bool {
		ttftMu.Lock()
		defer ttftMu.Unlock()
		return ttftTimedOut
	}

	upstreamReq := req.Clone()
	upstreamReq.Model = target.Model

	start := r.clock.Now()
	stream, err := prov.ChatCompletionStream(attemptCtx, upstreamReq)
	if err != nil {
		stopTimer()
		cancelAttempt()
		elapsed := r.clock.Now().Sub(start)

		if parentCtx.Err() != nil {
			if isProbe && !forcedProbe {
				cb.CancelProbe()
			}
			return nil, false, parentCtx.Err()
		}
		if isTimedOut() {
			cb.RecordFailure(elapsed, isProbe && !forcedProbe)
			return nil, true, fmt.Errorf("provider %s: %w (%s)", prov.Name(), ErrTTFTTimeout, target.TTFTTimeout)
		}
		if isRetryableError(err) {
			cb.RecordFailure(elapsed, isProbe && !forcedProbe)
			return nil, true, err
		}
		if isProbe && !forcedProbe {
			cb.CancelProbe()
		}
		return nil, false, err
	}

	// Pre-first-byte buffering: wait for the first valid content token before returning
	// to the downstream HTTP handler so we can transparently fail over if upstream stalls or aborts.
	buffered := make([]*openai.ChatCompletionChunk, 0, 2)
	for {
		chunk, recvErr := stream.Recv()
		if recvErr != nil {
			stopTimer()
			_ = stream.Close()
			cancelAttempt()
			elapsed := r.clock.Now().Sub(start)

			if parentCtx.Err() != nil {
				if isProbe && !forcedProbe {
					cb.CancelProbe()
				}
				return nil, false, parentCtx.Err()
			}
			if isTimedOut() {
				cb.RecordFailure(elapsed, isProbe && !forcedProbe)
				return nil, true, fmt.Errorf("provider %s: %w (%s)", prov.Name(), ErrTTFTTimeout, target.TTFTTimeout)
			}
			if errors.Is(recvErr, io.EOF) {
				cb.RecordFailure(elapsed, isProbe && !forcedProbe)
				return nil, true, fmt.Errorf("provider %s closed stream before emitting first token", prov.Name())
			}
			cb.RecordFailure(elapsed, isProbe && !forcedProbe)
			return nil, true, recvErr
		}

		buffered = append(buffered, chunk)
		if chunk.HasContentToken() {
			ttftMu.Lock()
			if ttftTimedOut {
				ttftMu.Unlock()
				stopTimer()
				_ = stream.Close()
				cancelAttempt()
				elapsed := r.clock.Now().Sub(start)
				cb.RecordFailure(elapsed, isProbe && !forcedProbe)
				return nil, true, fmt.Errorf("provider %s: %w (%s)", prov.Name(), ErrTTFTTimeout, target.TTFTTimeout)
			}
			gotFirstTok = true
			ttftMu.Unlock()
			stopTimer()

			ttft := r.clock.Now().Sub(start)
			if forcedProbe {
				cb.RecordForcedProbeSuccess(ttft)
			} else {
				cb.RecordSuccess(ttft, isProbe)
			}

			return &StreamResult{
				Stream: &bufferedStreamReader{
					buffered: buffered,
					inner:    stream,
					cancel:   cancelAttempt,
					ttft:     ttft,
				},
				Provider: prov.Name(),
				Model:    target.Model,
				TTFT:     ttft,
			}, false, nil
		}
	}
}

func (r *Router) leastRecentlyFailed(targets []config.RouteTarget) config.RouteTarget {
	best := targets[0]
	bestTime := r.breakers[best.Provider].LastFailureAt()

	for _, t := range targets[1:] {
		ts := r.breakers[t.Provider].LastFailureAt()
		if ts.Before(bestTime) {
			best = t
			bestTime = ts
		}
	}
	return best
}

func classifyFailoverReason(err error) string {
	if err == nil {
		return "unknown"
	}
	if errors.Is(err, ErrTTFTTimeout) {
		return "ttft_timeout"
	}
	var upErr *provider.UpstreamError
	if errors.As(err, &upErr) {
		if upErr.StatusCode == http.StatusTooManyRequests {
			return "http_429"
		}
		if upErr.StatusCode >= 500 {
			return "http_5xx"
		}
		return fmt.Sprintf("http_%d", upErr.StatusCode)
	}
	if errors.Is(err, io.EOF) {
		return "premature_eof"
	}
	return "transport_error"
}

func isRetryableError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrTTFTTimeout) {
		return true
	}
	var upErr *provider.UpstreamError
	if errors.As(err, &upErr) {
		if upErr.Retryable() || upErr.StatusCode == http.StatusRequestTimeout {
			return true
		}
		return false
	}
	// Network / transport / EOF errors before response completion are retryable on another provider.
	return true
}

type bufferedStreamReader struct {
	buffered  []*openai.ChatCompletionChunk
	idx       int
	inner     provider.StreamReader
	cancel    context.CancelFunc
	ttft      time.Duration
	closeOnce sync.Once
}

func (b *bufferedStreamReader) Recv() (*openai.ChatCompletionChunk, error) {
	if b.idx < len(b.buffered) {
		ch := b.buffered[b.idx]
		b.buffered[b.idx] = nil
		b.idx++
		return ch, nil
	}
	return b.inner.Recv()
}

func (b *bufferedStreamReader) Usage() *openai.Usage {
	return b.inner.Usage()
}

func (b *bufferedStreamReader) TTFT() time.Duration {
	if b.ttft > 0 {
		return b.ttft
	}
	return b.inner.TTFT()
}

func (b *bufferedStreamReader) Close() error {
	var err error
	b.closeOnce.Do(func() {
		if b.inner != nil {
			err = b.inner.Close()
		}
		if b.cancel != nil {
			b.cancel()
		}
	})
	return err
}
