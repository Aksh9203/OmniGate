package guardrails

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"regexp"

	"github.com/Aksh9203/omnigate/internal/config"
	"github.com/Aksh9203/omnigate/internal/openai"
)

// Engine orchestrates all configured input & output guardrails (request bounds,
// prompt injection, PII/secret DLP, custom regex denylist, and optional plugins).
type Engine struct {
	cfg           config.GuardrailsConfig
	dlp           *DLPScanner
	injection     *InjectionDetector
	denylist      []*regexp.Regexp
	denyAction    Action
	inputPlugins  []InputPlugin
	outputPlugins []OutputPlugin
}

// NewEngine compiles and initializes the Guardrails Engine from config.
func NewEngine(cfg config.GuardrailsConfig) (*Engine, error) {
	var dlp *DLPScanner
	if cfg.PII.IsEnabled() {
		dlp = NewDLPScanner(Action(cfg.PII.Action), Action(cfg.PII.SecretAction))
	}

	var inj *InjectionDetector
	if cfg.PromptInjection.IsEnabled() {
		inj = NewInjectionDetector(Action(cfg.PromptInjection.Action), cfg.PromptInjection.Threshold)
	}

	compiledDeny := make([]*regexp.Regexp, 0, len(cfg.Denylist.Patterns))
	for i, raw := range cfg.Denylist.Patterns {
		re, err := regexp.Compile(raw)
		if err != nil {
			return nil, fmt.Errorf("compile denylist pattern[%d] %q: %w", i, raw, err)
		}
		compiledDeny = append(compiledDeny, re)
	}

	denyAct := Action(cfg.Denylist.Action)
	if denyAct == "" {
		denyAct = ActionBlock
	}

	return &Engine{
		cfg:        cfg,
		dlp:        dlp,
		injection:  inj,
		denylist:   compiledDeny,
		denyAction: denyAct,
	}, nil
}

// RegisterInputPlugin adds a custom/ML input guardrail plugin.
func (e *Engine) RegisterInputPlugin(p InputPlugin) {
	if e != nil && p != nil {
		e.inputPlugins = append(e.inputPlugins, p)
	}
}

// RegisterOutputPlugin adds a custom/ML output guardrail plugin.
func (e *Engine) RegisterOutputPlugin(p OutputPlugin) {
	if e != nil && p != nil {
		e.outputPlugins = append(e.outputPlugins, p)
	}
}

// ShouldScanOutput reports whether output scanning is active.
func (e *Engine) ShouldScanOutput() bool {
	if e == nil || !e.cfg.Enabled {
		return false
	}
	return (e.dlp != nil && e.cfg.PII.ShouldScanOutput()) || len(e.denylist) > 0 || len(e.outputPlugins) > 0
}

// EvaluateInput validates bounds, scans for prompt injection, runs DLP & denylist on messages,
// and executes any registered input plugins. Returns a safely cloned (possibly redacted) request.
func (e *Engine) EvaluateInput(ctx context.Context, req *openai.ChatCompletionRequest, tenantMaxOutput int) (*openai.ChatCompletionRequest, EvalResult) {
	if e == nil || !e.cfg.Enabled || req == nil {
		return req, EvalResult{}
	}

	var agg EvalResult

	// 1. Structural request bounds (messages count, total prompt chars, max_tokens ceiling).
	if e.cfg.MaxMessages > 0 && len(req.Messages) > e.cfg.MaxMessages {
		agg.Blocked = true
		agg.CacheTainted = true
		agg.BlockReason = fmt.Sprintf("request exceeds max_messages limit (%d > %d)", len(req.Messages), e.cfg.MaxMessages)
		agg.Findings = append(agg.Findings, Finding{
			Rule:      "max_messages",
			Category:  "bounds",
			Direction: DirectionInput,
			Action:    ActionBlock,
		})
		return req, agg
	}

	totalChars := 0
	for _, m := range req.Messages {
		totalChars += len(m.Content.Text())
	}
	if e.cfg.MaxPromptChars > 0 && totalChars > e.cfg.MaxPromptChars {
		agg.Blocked = true
		agg.CacheTainted = true
		agg.BlockReason = fmt.Sprintf("request exceeds max_prompt_chars limit (%d > %d)", totalChars, e.cfg.MaxPromptChars)
		agg.Findings = append(agg.Findings, Finding{
			Rule:      "max_prompt_chars",
			Category:  "bounds",
			Direction: DirectionInput,
			Action:    ActionBlock,
		})
		return req, agg
	}

	maxOut := e.cfg.MaxOutputTokens
	if tenantMaxOutput > 0 && (maxOut == 0 || tenantMaxOutput < maxOut) {
		maxOut = tenantMaxOutput
	}
	if maxOut > 0 {
		if req.MaxTokens != nil && *req.MaxTokens > maxOut {
			agg.Blocked = true
			agg.CacheTainted = true
			agg.BlockReason = fmt.Sprintf("requested max_tokens exceeds policy ceiling (%d > %d)", *req.MaxTokens, maxOut)
			agg.Findings = append(agg.Findings, Finding{
				Rule:      "max_output_tokens",
				Category:  "bounds",
				Direction: DirectionInput,
				Action:    ActionBlock,
			})
			return req, agg
		}
		if req.MaxCompletionTokens != nil && *req.MaxCompletionTokens > maxOut {
			agg.Blocked = true
			agg.CacheTainted = true
			agg.BlockReason = fmt.Sprintf("requested max_completion_tokens exceeds policy ceiling (%d > %d)", *req.MaxCompletionTokens, maxOut)
			agg.Findings = append(agg.Findings, Finding{
				Rule:      "max_output_tokens",
				Category:  "bounds",
				Direction: DirectionInput,
				Action:    ActionBlock,
			})
			return req, agg
		}
	}

	outReq := req
	cloned := false
	ensureClone := func() {
		if !cloned {
			outReq = req.Clone()
			cloned = true
		}
	}

	// If a policy ceiling is configured and the caller omitted both output-token limits,
	// enforce the ceiling explicitly so upstreams cannot apply a higher provider default.
	if maxOut > 0 {
		hasMaxTok := req.MaxTokens != nil && *req.MaxTokens > 0
		hasMaxComp := req.MaxCompletionTokens != nil && *req.MaxCompletionTokens > 0
		if !hasMaxTok && !hasMaxComp {
			ensureClone()
			capVal := maxOut
			outReq.MaxTokens = &capVal
		}
	}

	// 2. Scan each message: prompt injection (non-system only), DLP (all messages), denylist (non-system).
	for i := range req.Messages {
		msg := req.Messages[i]
		text := msg.Content.Text()
		if text == "" {
			continue
		}
		isSystem := msg.Role == "system" || msg.Role == "developer"

		if !isSystem && e.injection != nil {
			injRes := e.injection.Inspect(text)
			mergeEval(&agg, injRes)
			if agg.Blocked {
				return req, agg
			}
		}

		trimmedRaw := bytes.TrimSpace(msg.Content.Raw)
		if len(trimmedRaw) > 0 && trimmedRaw[0] == '[' {
			updatedRaw, partChanged, partRes := e.scanMultimodalContent(trimmedRaw, isSystem)
			mergeEval(&agg, partRes)
			if agg.Blocked {
				return req, agg
			}
			if partChanged {
				ensureClone()
				outReq.Messages[i].Content = openai.MessageContent{Raw: updatedRaw}
			}
			continue
		}

		updatedText := text
		if e.dlp != nil {
			var dlpRes EvalResult
			updatedText, dlpRes = e.dlp.Scan(updatedText, DirectionInput)
			mergeEval(&agg, dlpRes)
			if agg.Blocked {
				return req, agg
			}
		}

		if !isSystem && len(e.denylist) > 0 {
			var denyRes EvalResult
			updatedText, denyRes = e.scanDenylist(updatedText, DirectionInput)
			mergeEval(&agg, denyRes)
			if agg.Blocked {
				return req, agg
			}
		}

		if updatedText != text {
			ensureClone()
			outReq.Messages[i].Content = openai.StringContent(updatedText)
		}
	}

	// 3. Optional external/ML input guardrail plugins.
	for _, plugin := range e.inputPlugins {
		if err := ctx.Err(); err != nil {
			break
		}
		pRes, err := plugin.EvaluateInput(ctx, outReq)
		if err != nil {
			continue
		}
		mergeEval(&agg, pRes)
		if agg.Blocked {
			return req, agg
		}
	}

	return outReq, agg
}

// EvaluateOutputText runs output DLP, denylist, and output plugins on generated text.
func (e *Engine) EvaluateOutputText(ctx context.Context, text string) (string, EvalResult) {
	if e == nil || !e.cfg.Enabled || text == "" {
		return text, EvalResult{}
	}

	var agg EvalResult
	out := text

	if e.dlp != nil && e.cfg.PII.ShouldScanOutput() {
		var dlpRes EvalResult
		out, dlpRes = e.dlp.Scan(out, DirectionOutput)
		mergeEval(&agg, dlpRes)
		if agg.Blocked {
			return text, agg
		}
	}

	if len(e.denylist) > 0 {
		var denyRes EvalResult
		out, denyRes = e.scanDenylist(out, DirectionOutput)
		mergeEval(&agg, denyRes)
		if agg.Blocked {
			return text, agg
		}
	}

	for _, plugin := range e.outputPlugins {
		if err := ctx.Err(); err != nil {
			break
		}
		pRes, err := plugin.EvaluateOutput(ctx, out)
		if err != nil {
			continue
		}
		mergeEval(&agg, pRes)
		if agg.Blocked {
			return text, agg
		}
	}

	return out, agg
}

// EvaluateOutputResponse runs output guardrails on a non-streaming ChatCompletionResponse.
func (e *Engine) EvaluateOutputResponse(ctx context.Context, resp *openai.ChatCompletionResponse) (*openai.ChatCompletionResponse, EvalResult) {
	if e == nil || !e.ShouldScanOutput() || resp == nil {
		return resp, EvalResult{}
	}

	var agg EvalResult
	for i := range resp.Choices {
		text := resp.Choices[i].Message.Content.Text()
		if text == "" {
			continue
		}
		updated, res := e.EvaluateOutputText(ctx, text)
		mergeEval(&agg, res)
		if res.Blocked {
			resp.Choices[i].Message.Content = openai.StringContent("")
			resp.Choices[i].FinishReason = openai.StringPtr("content_filter")
			continue
		}
		if updated != text {
			resp.Choices[i].Message.Content = openai.StringContent(updated)
		}
	}
	return resp, agg
}

func (e *Engine) hasBlockingOutputPolicy() bool {
	if e == nil || !e.cfg.Enabled {
		return false
	}
	if e.dlp != nil && e.cfg.PII.ShouldScanOutput() {
		if e.dlp.piiAction == ActionBlock || e.dlp.secretAction == ActionBlock {
			return true
		}
	}
	if len(e.denylist) > 0 && e.denyAction == ActionBlock {
		return true
	}
	return len(e.outputPlugins) > 0
}

func (e *Engine) outputMatchSpans(text string) [][2]int {
	if e == nil || !e.cfg.Enabled || text == "" {
		return nil
	}
	var spans [][2]int
	if e.dlp != nil && e.cfg.PII.ShouldScanOutput() {
		spans = append(spans, e.dlp.candidateSpans(text)...)
	}
	for _, re := range e.denylist {
		for _, loc := range re.FindAllStringIndex(text, -1) {
			spans = append(spans, [2]int{loc[0], loc[1]})
		}
	}
	return spans
}

func (e *Engine) scanMultimodalContent(raw []byte, isSystem bool) (json.RawMessage, bool, EvalResult) {
	var parts []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &parts); err != nil {
		// Fallback to plain-text scan if content array is non-standard.
		text := openai.MessageContent{Raw: raw}.Text()
		updated := text
		var agg EvalResult
		if e.dlp != nil {
			var r EvalResult
			updated, r = e.dlp.Scan(updated, DirectionInput)
			mergeEval(&agg, r)
			if agg.Blocked {
				return raw, false, agg
			}
		}
		if !isSystem && len(e.denylist) > 0 {
			var r EvalResult
			updated, r = e.scanDenylist(updated, DirectionInput)
			mergeEval(&agg, r)
			if agg.Blocked {
				return raw, false, agg
			}
		}
		if updated != text {
			return openai.StringContent(updated).Raw, true, agg
		}
		return raw, false, agg
	}

	var agg EvalResult
	changed := false
	for i := range parts {
		textRaw, ok := parts[i]["text"]
		if !ok {
			continue
		}
		var text string
		if err := json.Unmarshal(textRaw, &text); err != nil || text == "" {
			continue
		}
		updated := text
		if e.dlp != nil {
			var dlpRes EvalResult
			updated, dlpRes = e.dlp.Scan(updated, DirectionInput)
			mergeEval(&agg, dlpRes)
			if agg.Blocked {
				return raw, false, agg
			}
		}
		if !isSystem && len(e.denylist) > 0 {
			var denyRes EvalResult
			updated, denyRes = e.scanDenylist(updated, DirectionInput)
			mergeEval(&agg, denyRes)
			if agg.Blocked {
				return raw, false, agg
			}
		}
		if updated != text {
			encoded, err := json.Marshal(updated)
			if err == nil {
				parts[i]["text"] = encoded
				changed = true
			}
		}
	}
	if !changed {
		return raw, false, agg
	}
	marshaled, err := json.Marshal(parts)
	if err != nil {
		return raw, false, agg
	}
	return marshaled, true, agg
}

func (e *Engine) scanDenylist(text string, dir Direction) (string, EvalResult) {
	var res EvalResult
	out := text
	for idx, re := range e.denylist {
		if !re.MatchString(out) {
			continue
		}
		ruleName := fmt.Sprintf("denylist_%d", idx)
		res.CacheTainted = true
		res.Findings = append(res.Findings, Finding{
			Rule:      ruleName,
			Category:  "denylist",
			Direction: dir,
			Action:    e.denyAction,
			Score:     1.0,
		})
		switch e.denyAction {
		case ActionBlock:
			res.Blocked = true
			if res.BlockReason == "" {
				res.BlockReason = fmt.Sprintf("content blocked by %s policy (%s)", dir, ruleName)
			}
			return text, res
		case ActionRedact:
			out = re.ReplaceAllString(out, "[REDACTED_POLICY]")
			res.Redacted = true
		}
	}
	return out, res
}

func mergeEval(dst *EvalResult, src EvalResult) {
	if src.Blocked {
		dst.Blocked = true
		if dst.BlockReason == "" {
			dst.BlockReason = src.BlockReason
		}
	}
	if src.Redacted {
		dst.Redacted = true
	}
	if src.CacheTainted {
		dst.CacheTainted = true
	}
	if len(src.Findings) > 0 {
		dst.Findings = append(dst.Findings, src.Findings...)
	}
}
