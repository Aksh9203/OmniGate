package router

import (
	"math"
	"sort"
	"sync"
	"time"

	"github.com/Aksh9203/omnigate/internal/config"
)

// State represents the lifecycle state of a provider circuit breaker.
type State string

const (
	StateClosed   State = "CLOSED"
	StateOpen     State = "OPEN"
	StateHalfOpen State = "HALF_OPEN"
)

const maxTTFTPerBucket = 128

// Clock provides current time so circuit breaker tests can inject a deterministic fake clock.
type Clock interface {
	Now() time.Time
}

// RealClock delegates to time.Now.
type RealClock struct{}

// Now returns the current wall-clock time.
func (RealClock) Now() time.Time { return time.Now() }

// CircuitSnapshot is a read-only point-in-time view of a provider's circuit breaker
// for Prometheus metrics and admin diagnostics.
type CircuitSnapshot struct {
	Provider      string        `json:"provider"`
	State         State         `json:"state"`
	TotalSamples  int64         `json:"total_samples"`
	ErrorCount    int64         `json:"error_count"`
	SlowCount     int64         `json:"slow_count"`
	ErrorRate     float64       `json:"error_rate"`
	SlowRate      float64       `json:"slow_rate"`
	P95TTFT       time.Duration `json:"p95_ttft"`
	Transitions   int64         `json:"transitions"`
	LastFailureAt time.Time     `json:"last_failure_at,omitempty"`
	OpenedAt      time.Time     `json:"opened_at,omitempty"`
}

type timeBucket struct {
	id      int64
	valid   bool
	total   int64
	errors  int64
	slow    int64
	ttfts   []time.Duration
	nextIdx int
}

func (b *timeBucket) reset(id int64) {
	b.id = id
	b.valid = true
	b.total = 0
	b.errors = 0
	b.slow = 0
	b.ttfts = b.ttfts[:0]
	b.nextIdx = 0
}

func (b *timeBucket) addTTFT(d time.Duration) {
	if d <= 0 {
		return
	}
	if len(b.ttfts) < maxTTFTPerBucket {
		b.ttfts = append(b.ttfts, d)
		return
	}
	b.ttfts[b.nextIdx] = d
	b.nextIdx = (b.nextIdx + 1) % maxTTFTPerBucket
}

// CircuitBreaker tracks provider health over a time-bucketed sliding window, tripping
// CLOSED -> OPEN on either elevated error ratio or elevated TTFT SLO breach ratio.
type CircuitBreaker struct {
	provider string
	cfg      config.CircuitBreakerConfig
	clock    Clock

	numBuckets int
	bucketDur  time.Duration

	mu                sync.Mutex
	state             State
	buckets           []timeBucket
	openedAt          time.Time
	lastFailureAt     time.Time
	transitions       int64
	halfOpenInFlight  int
	halfOpenSuccesses int
}

// NewCircuitBreaker constructs a thread-safe TTFT-aware circuit breaker for one provider.
func NewCircuitBreaker(providerName string, cfg config.CircuitBreakerConfig, clock Clock) *CircuitBreaker {
	cfg = normalizeCBConfig(cfg)
	if clock == nil {
		clock = RealClock{}
	}
	numBuckets := max(int(cfg.Window/cfg.BucketDuration), 1)
	return &CircuitBreaker{
		provider:   providerName,
		cfg:        cfg,
		clock:      clock,
		numBuckets: numBuckets,
		bucketDur:  cfg.BucketDuration,
		state:      StateClosed,
		buckets:    make([]timeBucket, numBuckets),
	}
}

func normalizeCBConfig(cfg config.CircuitBreakerConfig) config.CircuitBreakerConfig {
	if cfg.Window <= 0 {
		cfg.Window = 30 * time.Second
	}
	if cfg.BucketDuration <= 0 || cfg.BucketDuration > cfg.Window {
		cfg.BucketDuration = 1 * time.Second
		if cfg.BucketDuration > cfg.Window {
			cfg.BucketDuration = cfg.Window
		}
	}
	if cfg.MinSamples < 1 {
		cfg.MinSamples = 5
	}
	if cfg.MaxErrorRate <= 0 || cfg.MaxErrorRate > 1 {
		cfg.MaxErrorRate = 0.30
	}
	if cfg.TTFTSLO <= 0 {
		cfg.TTFTSLO = 1500 * time.Millisecond
	}
	if cfg.MaxSlowRate <= 0 || cfg.MaxSlowRate > 1 {
		cfg.MaxSlowRate = 0.50
	}
	if cfg.OpenCooldown <= 0 {
		cfg.OpenCooldown = 15 * time.Second
	}
	if cfg.ProbeRequests < 1 {
		cfg.ProbeRequests = 3
	}
	return cfg
}

// Allow checks whether a request is permitted to execute against this provider.
// Returns (allowed, isProbe). When OPEN cooldown has elapsed, transitions OPEN -> HALF_OPEN.
func (cb *CircuitBreaker) Allow() (bool, bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.clock.Now()

	switch cb.state {
	case StateClosed:
		return true, false

	case StateOpen:
		if now.Sub(cb.openedAt) < cb.cfg.OpenCooldown {
			return false, false
		}
		cb.transitionLocked(StateHalfOpen)
		cb.halfOpenInFlight = 1
		cb.halfOpenSuccesses = 0
		return true, true

	case StateHalfOpen:
		if cb.halfOpenInFlight+cb.halfOpenSuccesses >= cb.cfg.ProbeRequests {
			return false, false
		}
		cb.halfOpenInFlight++
		return true, true
	}

	return true, false
}

// CancelProbe releases an in-flight half-open probe slot when a request is aborted by the client
// (so client cancellations neither poison the circuit nor wedge half-open probing).
func (cb *CircuitBreaker) CancelProbe() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == StateHalfOpen && cb.halfOpenInFlight > 0 {
		cb.halfOpenInFlight--
	}
}

// RecordSuccess records a successful provider response along with its observed TTFT.
// If ttft exceeds the configured TTFT SLO, it is counted as a slow breach and can trip
// the circuit breaker on TTFT degradation alone.
func (cb *CircuitBreaker) RecordSuccess(ttft time.Duration, isProbe bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.clock.Now()
	isSlow := cb.cfg.TTFTSLO > 0 && ttft > cb.cfg.TTFTSLO

	b := cb.currentBucketLocked(now)
	b.total++
	if isSlow {
		b.slow++
	}
	b.addTTFT(ttft)

	switch cb.state {
	case StateHalfOpen:
		if isProbe && cb.halfOpenInFlight > 0 {
			cb.halfOpenInFlight--
		}
		if isSlow {
			// A slow probe breaching TTFT SLO re-opens the circuit immediately.
			cb.lastFailureAt = now
			cb.openedAt = now
			cb.halfOpenInFlight = 0
			cb.halfOpenSuccesses = 0
			cb.transitionLocked(StateOpen)
			return
		}
		cb.halfOpenSuccesses++
		if cb.halfOpenSuccesses >= cb.cfg.ProbeRequests {
			cb.resetBucketsLocked()
			cb.halfOpenInFlight = 0
			cb.halfOpenSuccesses = 0
			cb.transitionLocked(StateClosed)
		}

	case StateOpen:
		// Ignore stale HALF_OPEN probes completing after a sibling probe already re-opened
		// the circuit; explicit all-OPEN fallback probes call RecordForcedProbeSuccess.

	case StateClosed:
		cb.evaluateTripLocked(now)
	}
}

// RecordForcedProbeSuccess records a successful all-OPEN fallback probe (used when every
// target in a route chain was OPEN and the router probed the least-recently-failed provider).
func (cb *CircuitBreaker) RecordForcedProbeSuccess(ttft time.Duration) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.clock.Now()
	isSlow := cb.cfg.TTFTSLO > 0 && ttft > cb.cfg.TTFTSLO

	b := cb.currentBucketLocked(now)
	b.total++
	if isSlow {
		b.slow++
	}
	b.addTTFT(ttft)

	switch cb.state {
	case StateOpen:
		if !isSlow {
			if cb.cfg.ProbeRequests <= 1 {
				cb.resetBucketsLocked()
				cb.halfOpenInFlight = 0
				cb.halfOpenSuccesses = 0
				cb.transitionLocked(StateClosed)
			} else {
				cb.halfOpenInFlight = 0
				cb.halfOpenSuccesses = 1
				cb.transitionLocked(StateHalfOpen)
			}
		}
	case StateHalfOpen:
		if isSlow {
			cb.lastFailureAt = now
			cb.openedAt = now
			cb.halfOpenInFlight = 0
			cb.halfOpenSuccesses = 0
			cb.transitionLocked(StateOpen)
			return
		}
		cb.halfOpenSuccesses++
		if cb.halfOpenSuccesses >= cb.cfg.ProbeRequests {
			cb.resetBucketsLocked()
			cb.halfOpenInFlight = 0
			cb.halfOpenSuccesses = 0
			cb.transitionLocked(StateClosed)
		}
	case StateClosed:
		cb.evaluateTripLocked(now)
	}
}

// RecordFailure records a provider error (429, 5xx, transport timeout, TTFT timeout, premature EOF).
func (cb *CircuitBreaker) RecordFailure(ttft time.Duration, isProbe bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.clock.Now()
	cb.lastFailureAt = now

	b := cb.currentBucketLocked(now)
	b.total++
	b.errors++
	if cb.cfg.TTFTSLO > 0 && ttft > cb.cfg.TTFTSLO {
		b.slow++
	}
	b.addTTFT(ttft)

	switch cb.state {
	case StateHalfOpen:
		cb.openedAt = now
		cb.halfOpenInFlight = 0
		cb.halfOpenSuccesses = 0
		cb.transitionLocked(StateOpen)

	case StateOpen:
		// Forced probe failed; push cooldown forward and record latest failure time.
		cb.openedAt = now

	case StateClosed:
		cb.evaluateTripLocked(now)
	}
}

// State returns the current circuit breaker state.
func (cb *CircuitBreaker) State() State {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state
}

// LastFailureAt returns the timestamp of the most recent recorded failure.
func (cb *CircuitBreaker) LastFailureAt() time.Time {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.lastFailureAt
}

// Snapshot returns a read-only summary of current sliding-window metrics and state.
func (cb *CircuitBreaker) Snapshot() CircuitSnapshot {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := cb.clock.Now()
	total, errs, slow, samples := cb.aggregateWindowLocked(now)

	var errRate, slowRate float64
	if total > 0 {
		errRate = float64(errs) / float64(total)
		slowRate = float64(slow) / float64(total)
	}

	return CircuitSnapshot{
		Provider:      cb.provider,
		State:         cb.state,
		TotalSamples:  total,
		ErrorCount:    errs,
		SlowCount:     slow,
		ErrorRate:     errRate,
		SlowRate:      slowRate,
		P95TTFT:       computeP95(samples),
		Transitions:   cb.transitions,
		LastFailureAt: cb.lastFailureAt,
		OpenedAt:      cb.openedAt,
	}
}

func (cb *CircuitBreaker) evaluateTripLocked(now time.Time) {
	total, errs, slow := cb.aggregateCountsLocked(now)
	if total < int64(cb.cfg.MinSamples) {
		return
	}
	errorRate := float64(errs) / float64(total)
	slowRate := float64(slow) / float64(total)
	if errorRate > cb.cfg.MaxErrorRate || slowRate > cb.cfg.MaxSlowRate {
		cb.openedAt = now
		cb.lastFailureAt = now
		cb.halfOpenInFlight = 0
		cb.halfOpenSuccesses = 0
		cb.transitionLocked(StateOpen)
	}
}

func (cb *CircuitBreaker) aggregateCountsLocked(now time.Time) (total, errs, slow int64) {
	curID := cb.bucketID(now)
	minID := curID - int64(cb.numBuckets) + 1

	for i := range cb.buckets {
		b := &cb.buckets[i]
		if !b.valid || b.id < minID || b.id > curID {
			continue
		}
		total += b.total
		errs += b.errors
		slow += b.slow
	}
	return total, errs, slow
}

func (cb *CircuitBreaker) transitionLocked(next State) {
	if cb.state != next {
		cb.state = next
		cb.transitions++
	}
}

func (cb *CircuitBreaker) bucketID(now time.Time) int64 {
	return now.UnixNano() / cb.bucketDur.Nanoseconds()
}

func (cb *CircuitBreaker) bucketSlot(id int64) int {
	n := int64(cb.numBuckets)
	return int(((id % n) + n) % n)
}

func (cb *CircuitBreaker) currentBucketLocked(now time.Time) *timeBucket {
	id := cb.bucketID(now)
	slot := cb.bucketSlot(id)
	b := &cb.buckets[slot]
	if !b.valid || b.id != id {
		b.reset(id)
	}
	return b
}

func (cb *CircuitBreaker) resetBucketsLocked() {
	for i := range cb.buckets {
		cb.buckets[i].valid = false
		cb.buckets[i].total = 0
		cb.buckets[i].errors = 0
		cb.buckets[i].slow = 0
		cb.buckets[i].ttfts = cb.buckets[i].ttfts[:0]
		cb.buckets[i].nextIdx = 0
	}
}

func (cb *CircuitBreaker) aggregateWindowLocked(now time.Time) (total, errs, slow int64, samples []time.Duration) {
	curID := cb.bucketID(now)
	minID := curID - int64(cb.numBuckets) + 1

	for i := range cb.buckets {
		b := &cb.buckets[i]
		if !b.valid || b.id < minID || b.id > curID {
			continue
		}
		total += b.total
		errs += b.errors
		slow += b.slow
		samples = append(samples, b.ttfts...)
	}
	return total, errs, slow, samples
}

func computeP95(samples []time.Duration) time.Duration {
	n := len(samples)
	if n == 0 {
		return 0
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	idx := int(math.Ceil(0.95*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return samples[idx]
}
