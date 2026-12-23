package router

import (
	"sync"
	"testing"
	"time"

	"github.com/Aksh9203/omnigate/internal/config"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	f.now = f.now.Add(d)
	f.mu.Unlock()
}

func testCBConfig() config.CircuitBreakerConfig {
	return config.CircuitBreakerConfig{
		Window:         30 * time.Second,
		BucketDuration: 1 * time.Second,
		MinSamples:     5,
		MaxErrorRate:   0.30,
		TTFTSLO:        500 * time.Millisecond,
		MaxSlowRate:    0.50,
		OpenCooldown:   15 * time.Second,
		ProbeRequests:  3,
	}
}

func TestCircuitBreakerTripsOnErrorRate(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	cb := NewCircuitBreaker("openai-primary", testCBConfig(), clk)

	// 4 failures is below MinSamples=5 -> must remain CLOSED.
	for i := 0; i < 4; i++ {
		allowed, probe := cb.Allow()
		if !allowed || probe {
			t.Fatalf("sample %d: expected allowed=true probe=false, got allowed=%v probe=%v", i, allowed, probe)
		}
		cb.RecordFailure(50*time.Millisecond, probe)
	}
	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED below min_samples, got %s", cb.State())
	}

	// 5th sample is success -> 4/5 = 0.80 > 0.30 -> trips CLOSED -> OPEN.
	cb.RecordSuccess(50*time.Millisecond, false)
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN after error rate 0.80 > 0.30, got %s", cb.State())
	}

	// Requests blocked while OPEN before cooldown expires.
	clk.Advance(10 * time.Second)
	if allowed, _ := cb.Allow(); allowed {
		t.Fatal("expected Allow()=false while OPEN before cooldown")
	}

	snap := cb.Snapshot()
	if snap.State != StateOpen || snap.Transitions != 1 || snap.ErrorCount != 4 || snap.TotalSamples != 5 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
	if snap.ErrorRate < 0.79 || snap.ErrorRate > 0.81 {
		t.Fatalf("expected error rate ~0.80, got %.4f", snap.ErrorRate)
	}
}

func TestCircuitBreakerTripsOnTTFTBreachesAlone(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	cb := NewCircuitBreaker("openai-primary", testCBConfig(), clk)

	// 2 fast successes, 3 slow successes (TTFT > 500ms) -> 0% errors, 60% slow (> 50%).
	cb.RecordSuccess(100*time.Millisecond, false)
	cb.RecordSuccess(200*time.Millisecond, false)
	cb.RecordSuccess(650*time.Millisecond, false)
	cb.RecordSuccess(800*time.Millisecond, false)
	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED at 4 samples (< min_samples=5), got %s", cb.State())
	}

	cb.RecordSuccess(900*time.Millisecond, false)
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN from TTFT breaches alone (3/5=0.60 > 0.50), got %s", cb.State())
	}

	snap := cb.Snapshot()
	if snap.ErrorRate != 0 {
		t.Fatalf("expected 0 error rate, got %.4f", snap.ErrorRate)
	}
	if snap.SlowRate < 0.59 || snap.SlowRate > 0.61 {
		t.Fatalf("expected slow rate ~0.60, got %.4f", snap.SlowRate)
	}
	if snap.P95TTFT != 900*time.Millisecond {
		t.Fatalf("expected P95TTFT=900ms, got %s", snap.P95TTFT)
	}
	if snap.Transitions != 1 {
		t.Fatalf("expected 1 transition, got %d", snap.Transitions)
	}
}

func TestCircuitBreakerOpenHalfOpenClosedRecovery(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	cb := NewCircuitBreaker("openai-primary", testCBConfig(), clk)

	// Trip CLOSED -> OPEN.
	for i := 0; i < 5; i++ {
		cb.RecordFailure(20*time.Millisecond, false)
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN, got %s", cb.State())
	}

	// Advance past 15s cooldown -> first Allow() transitions OPEN -> HALF_OPEN.
	clk.Advance(15 * time.Second)
	for i := 0; i < 3; i++ {
		allowed, probe := cb.Allow()
		if !allowed || !probe {
			t.Fatalf("probe %d: expected allowed=true probe=true, got allowed=%v probe=%v", i, allowed, probe)
		}
	}
	if cb.State() != StateHalfOpen {
		t.Fatalf("expected HALF_OPEN, got %s", cb.State())
	}

	// 4th concurrent probe must be rejected while 3 probes are in flight.
	if allowed, _ := cb.Allow(); allowed {
		t.Fatal("expected 4th probe rejected while ProbeRequests=3 are in flight")
	}

	// Completing 3 fast probes transitions HALF_OPEN -> CLOSED.
	cb.RecordSuccess(50*time.Millisecond, true)
	if cb.State() != StateHalfOpen {
		t.Fatalf("expected HALF_OPEN after 1/3 probes, got %s", cb.State())
	}
	cb.RecordSuccess(60*time.Millisecond, true)
	if cb.State() != StateHalfOpen {
		t.Fatalf("expected HALF_OPEN after 2/3 probes, got %s", cb.State())
	}
	cb.RecordSuccess(70*time.Millisecond, true)
	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED after 3/3 successful probes, got %s", cb.State())
	}

	snap := cb.Snapshot()
	if snap.Transitions != 3 {
		t.Fatalf("expected 3 transitions (CLOSED->OPEN->HALF_OPEN->CLOSED), got %d", snap.Transitions)
	}
	if snap.ErrorCount != 0 {
		t.Fatalf("expected buckets reset after closing, got error_count=%d", snap.ErrorCount)
	}
}

func TestCircuitBreakerHalfOpenProbeFailureReopens(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	cb := NewCircuitBreaker("openai-primary", testCBConfig(), clk)

	// Trip CLOSED -> OPEN.
	for i := 0; i < 5; i++ {
		cb.RecordFailure(20*time.Millisecond, false)
	}
	clk.Advance(16 * time.Second)

	allowed, probe := cb.Allow()
	if !allowed || !probe || cb.State() != StateHalfOpen {
		t.Fatalf("expected HALF_OPEN probe, got allowed=%v probe=%v state=%s", allowed, probe, cb.State())
	}

	// Any probe failure immediately re-opens the circuit.
	cb.RecordFailure(25*time.Millisecond, true)
	if cb.State() != StateOpen {
		t.Fatalf("expected immediate re-OPEN on probe failure, got %s", cb.State())
	}

	// Must stay OPEN for a fresh cooldown period.
	clk.Advance(14 * time.Second)
	if allowed, _ := cb.Allow(); allowed {
		t.Fatal("expected OPEN before fresh cooldown elapses")
	}

	// Advance past cooldown again, test that a TTFT-breaching slow probe also re-opens.
	clk.Advance(2 * time.Second)
	allowed, probe = cb.Allow()
	if !allowed || !probe || cb.State() != StateHalfOpen {
		t.Fatalf("expected HALF_OPEN on second cooldown, got state=%s", cb.State())
	}
	cb.RecordSuccess(1200*time.Millisecond, true) // > 500ms TTFTSLO
	if cb.State() != StateOpen {
		t.Fatalf("expected immediate re-OPEN on TTFT-breaching probe, got %s", cb.State())
	}
}

func TestCircuitBreakerSlidingWindowDecay(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	cb := NewCircuitBreaker("openai-primary", testCBConfig(), clk)

	// Record 4 failures (below min_samples=5).
	for i := 0; i < 4; i++ {
		cb.RecordFailure(20*time.Millisecond, false)
	}

	// Advance 31s past the 30s sliding window so all old errors decay.
	clk.Advance(31 * time.Second)

	snap := cb.Snapshot()
	if snap.TotalSamples != 0 || snap.ErrorCount != 0 {
		t.Fatalf("expected decayed window with 0 samples/errors, got %+v", snap)
	}

	// A single new success must NOT combine with decayed failures to trip the breaker.
	cb.RecordSuccess(20*time.Millisecond, false)
	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED after old errors decayed, got %s", cb.State())
	}
}

func TestCircuitBreakerConcurrentSafety(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	cb := NewCircuitBreaker("openai-primary", testCBConfig(), clk)

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if i%10 == 0 {
					clk.Advance(1 * time.Second)
				}
				allowed, probe := cb.Allow()
				if allowed {
					if (id+i)%4 == 0 {
						cb.RecordFailure(100*time.Millisecond, probe)
					} else {
						cb.RecordSuccess(50*time.Millisecond, probe)
					}
				}
				_ = cb.Snapshot()
			}
		}(g)
	}
	wg.Wait()
}

func TestCircuitBreakerStaleHalfOpenProbeDoesNotBypassCooldown(t *testing.T) {
	clk := newFakeClock(time.Unix(1700000000, 0))
	cb := NewCircuitBreaker("openai-primary", testCBConfig(), clk)

	// Trip CLOSED -> OPEN.
	for i := 0; i < 5; i++ {
		cb.RecordFailure(20*time.Millisecond, false)
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN, got %s", cb.State())
	}

	// Advance past cooldown and launch 2 concurrent HALF_OPEN probes.
	clk.Advance(16 * time.Second)
	a1, p1 := cb.Allow()
	a2, p2 := cb.Allow()
	if !a1 || !p1 || !a2 || !p2 || cb.State() != StateHalfOpen {
		t.Fatalf("expected 2 HALF_OPEN probes, got (%v,%v) (%v,%v) state=%s", a1, p1, a2, p2, cb.State())
	}

	// Probe 1 fails -> re-opens circuit immediately.
	cb.RecordFailure(20*time.Millisecond, p1)
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN after probe 1 failed, got %s", cb.State())
	}

	// Stale probe 2 completes later with fast success -> must NOT bypass OpenCooldown!
	cb.RecordSuccess(20*time.Millisecond, p2)
	if cb.State() != StateOpen {
		t.Fatalf("stale HALF_OPEN probe bypassed OpenCooldown and transitioned to %s", cb.State())
	}

	// Explicit all-OPEN forced fallback probe still recovers cleanly.
	cb.RecordForcedProbeSuccess(20 * time.Millisecond)
	if cb.State() != StateHalfOpen {
		t.Fatalf("expected HALF_OPEN after explicit forced probe success, got %s", cb.State())
	}
}
