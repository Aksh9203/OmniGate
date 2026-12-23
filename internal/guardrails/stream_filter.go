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
// to the client (holding back at least windowBytes plus any incomplete trailing match or
// open PEM block so variable-length tokens never leak suffixes and audit counts never multiply).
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

	// Fast read-only check when any blocking output policy/plugin is configured so we abort
	// upstream streams immediately without mutating f.buf or duplicating audit/redact findings.
	if f.engine.hasBlockingOutputPolicy() {
		_, checkRes := f.engine.EvaluateOutputText(ctx, f.buf)
		if checkRes.Blocked {
			f.mergeResult(checkRes)
			f.buf = ""
			return "", true
		}
	}

	if f.windowBytes <= 0 {
		scanned, res := f.engine.EvaluateOutputText(ctx, f.buf)
		f.mergeResult(res)
		f.buf = ""
		if res.Blocked {
			return "", true
		}
		return scanned, false
	}

	cut := f.safeCutIndex()
	if cut <= 0 {
		return "", false
	}

	ready := f.buf[:cut]
	f.buf = f.buf[cut:]

	scanned, res := f.engine.EvaluateOutputText(ctx, ready)
	f.mergeResult(res)
	if res.Blocked {
		f.buf = ""
		return "", true
	}
	return scanned, false
}

// safeCutIndex computes the largest byte offset in f.buf that is safe to finalize and emit
// without advancing into the lookahead window or splitting any active match or open PEM block.
func (f *StreamFilter) safeCutIndex() int {
	if len(f.buf) <= f.windowBytes {
		return 0
	}

	cut := len(f.buf) - f.windowBytes
	maxHold := max(16<<10, f.windowBytes*4)
	spans := f.engine.outputMatchSpans(f.buf)

	var openPEMStart int = -1
	if pemStart := pemBeginRe.FindStringIndex(f.buf); pemStart != nil {
		if pemEndRe.FindStringIndex(f.buf[pemStart[0]:]) == nil {
			openPEMStart = pemStart[0]
		}
	}

	// Pull cut backward to a fixed point so no match shorter than maxHold (including
	// overlapping matches or an open PEM block) is ever split or finalized inside the lookahead tail.
	for {
		prev := cut
		for _, sp := range spans {
			if sp[0] < cut && sp[1] > cut && len(f.buf)-sp[0] < maxHold {
				cut = sp[0]
			}
		}
		if openPEMStart >= 0 && openPEMStart < cut && len(f.buf)-openPEMStart < maxHold {
			cut = openPEMStart
		}
		if cut == prev {
			break
		}
	}

	// If a completed match exceeds maxHold and still straddles cut, advance to its end
	// so oversized completed blocks (e.g. >16 KiB PEM keys) flush intact without splitting.
	for _, sp := range spans {
		if sp[0] < cut && sp[1] > cut && sp[1] < len(f.buf) && len(f.buf)-sp[0] >= maxHold {
			cut = sp[1]
		}
	}

	// Align cleanly on a UTF-8 rune boundary.
	for cut > 0 && !utf8.RuneStart(f.buf[cut]) {
		cut--
	}
	return cut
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
