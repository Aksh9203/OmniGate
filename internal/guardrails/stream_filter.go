package guardrails

import (
	"context"
	"unicode/utf8"
)

// StreamFilter scans incremental SSE output tokens using a bounded sliding lookahead window
// so secrets, PII, or denylist terms split across chunk boundaries are caught reliably
// before flushing bytes downstream.
type StreamFilter struct {
	engine      *Engine
	windowBytes int

	buf          string
	blocked      bool
	redacted     bool
	cacheTainted bool
	blockReason  string
	findings     []Finding
}

// NewStreamFilter creates an SSE sliding-window output filter bound to Engine.
func (e *Engine) NewStreamFilter() *StreamFilter {
	win := 128
	if e != nil && e.cfg.OutputStreamWindow > 0 {
		win = e.cfg.OutputStreamWindow
	}
	return &StreamFilter{
		engine:      e,
		windowBytes: win,
	}
}

// Push feeds a streamed text delta and returns the safe prefix ready to flush immediately
// to the client (holding back at most windowBytes for cross-chunk pattern matching).
func (f *StreamFilter) Push(ctx context.Context, delta string) (emit string, blocked bool) {
	if f == nil || f.engine == nil || !f.engine.ShouldScanOutput() {
		return delta, false
	}
	if f.blocked {
		return "", true
	}
	if delta == "" {
		return "", false
	}

	f.buf += delta

	scanned, res := f.engine.EvaluateOutputText(ctx, f.buf)
	f.mergeResult(res)
	if res.Blocked {
		f.buf = ""
		return "", true
	}
	f.buf = scanned

	if f.windowBytes <= 0 || len(f.buf) <= f.windowBytes {
		return "", false
	}

	// Cut cleanly on a UTF-8 rune boundary leaving at least windowBytes in lookahead.
	cut := len(f.buf) - f.windowBytes
	for cut > 0 && !utf8.RuneStart(f.buf[cut]) {
		cut--
	}
	if cut <= 0 {
		return "", false
	}

	emit = f.buf[:cut]
	f.buf = f.buf[cut:]
	return emit, false
}

// Flush scans and returns any remaining lookahead tail when the upstream stream reaches EOF.
func (f *StreamFilter) Flush(ctx context.Context) (emit string, blocked bool) {
	if f == nil || f.engine == nil || !f.engine.ShouldScanOutput() {
		out := f.buf
		f.buf = ""
		return out, false
	}
	if f.blocked {
		f.buf = ""
		return "", true
	}
	if f.buf == "" {
		return "", false
	}

	scanned, res := f.engine.EvaluateOutputText(ctx, f.buf)
	f.mergeResult(res)
	f.buf = ""
	if res.Blocked {
		return "", true
	}
	return scanned, false
}

// Result returns the aggregated output guardrail result across the entire SSE stream.
func (f *StreamFilter) Result() EvalResult {
	if f == nil {
		return EvalResult{}
	}
	return EvalResult{
		Blocked:      f.blocked,
		Redacted:     f.redacted,
		CacheTainted: f.cacheTainted,
		BlockReason:  f.blockReason,
		Findings:     f.findings,
	}
}

func (f *StreamFilter) mergeResult(res EvalResult) {
	if res.Blocked {
		f.blocked = true
		if f.blockReason == "" {
			f.blockReason = res.BlockReason
		}
	}
	if res.Redacted {
		f.redacted = true
	}
	if res.CacheTainted {
		f.cacheTainted = true
	}
	if len(res.Findings) > 0 {
		f.findings = append(f.findings, res.Findings...)
	}
}
