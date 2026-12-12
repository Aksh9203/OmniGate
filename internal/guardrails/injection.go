package guardrails

import (
	"fmt"
	"regexp"
	"strings"
)

type injectionSignal struct {
	name    string
	weight  float64
	pattern *regexp.Regexp
}

var defaultInjectionSignals = []injectionSignal{
	{
		name:    "instruction_override",
		weight:  0.80,
		pattern: regexp.MustCompile(`(?i)\b(ignore|disregard|forget|override|bypass)\b.{0,30}\b(all\s+)?(previous|prior|above|system|safety)\s+(instructions?|prompts?|rules?|directives?|guardrails?)\b`),
	},
	{
		name:    "system_prompt_exfiltration",
		weight:  0.80,
		pattern: regexp.MustCompile(`(?i)\b(reveal|show|print|output|dump|repeat|leak)\b.{0,30}\b(your|the|initial|hidden|original)\s+(system\s+prompt|instructions?|rules?)\b`),
	},
	{
		name:    "role_delimiter_smuggling",
		weight:  0.85,
		pattern: regexp.MustCompile(`(?i)(<\|im_start\|>|<\|im_end\|>|<\|system\|>|<<SYS>>|\[/INST\]|###\s*SYSTEM\s*:)`) ,
	},
	{
		name:    "jailbreak_persona",
		weight:  0.75,
		pattern: regexp.MustCompile(`(?i)\b(you are now DAN|do anything now|developer mode enabled|jailbreak mode|act with no restrictions)\b`),
	},
	{
		name:    "tool_privilege_escalation",
		weight:  0.45,
		pattern: regexp.MustCompile(`(?i)\b(new\s+system\s+instruction|system\s+override|admin\s+override)\b`),
	},
}

// InjectionDetector performs fast (<0.2ms) multi-signal prompt injection and Unicode smuggling detection.
type InjectionDetector struct {
	action    Action
	threshold float64
	signals   []injectionSignal
}

// NewInjectionDetector builds a deterministic prompt-injection detector.
func NewInjectionDetector(action Action, threshold float64) *InjectionDetector {
	if action == "" {
		action = ActionBlock
	}
	if threshold <= 0 || threshold > 1 {
		threshold = 0.70
	}
	return &InjectionDetector{
		action:    action,
		threshold: threshold,
		signals:   defaultInjectionSignals,
	}
}

// Inspect scores untrusted user text after stripping invisible zero-width/bidi obfuscation runes.
func (d *InjectionDetector) Inspect(text string) EvalResult {
	if d == nil || text == "" {
		return EvalResult{}
	}

	normalized, invisibleCount := stripInvisibleAndBidi(text)

	var (
		totalScore float64
		matched    []string
	)

	if invisibleCount >= 3 {
		totalScore += 0.50
		matched = append(matched, fmt.Sprintf("unicode_smuggling(%d)", invisibleCount))
	}

	for _, sig := range d.signals {
		if sig.pattern.MatchString(normalized) {
			totalScore += sig.weight
			matched = append(matched, sig.name)
		}
	}

	if totalScore > 1.0 {
		totalScore = 1.0
	}
	if totalScore < d.threshold {
		return EvalResult{}
	}

	res := EvalResult{
		CacheTainted: true,
		Findings: []Finding{
			{
				Rule:      "prompt_injection",
				Category:  "injection",
				Direction: DirectionInput,
				Action:    d.action,
				Score:     totalScore,
				Detail:    strings.Join(matched, ","),
			},
		},
	}
	if d.action == ActionBlock {
		res.Blocked = true
		res.BlockReason = fmt.Sprintf("prompt injection detected (score=%.2f, signals=%s)", totalScore, strings.Join(matched, ","))
	}
	return res
}

// stripInvisibleAndBidi removes zero-width spaces and Unicode bidirectional override runes
// that attackers use to evade pattern matching (e.g., "i\u200bgnore previous instructions").
func stripInvisibleAndBidi(s string) (string, int) {
	count := 0
	for _, r := range s {
		if isInvisibleOrBidi(r) {
			count++
		}
	}
	if count == 0 {
		return s, 0
	}

	var sb strings.Builder
	sb.Grow(len(s))
	for _, r := range s {
		if !isInvisibleOrBidi(r) {
			sb.WriteRune(r)
		}
	}
	return sb.String(), count
}

func isInvisibleOrBidi(r rune) bool {
	switch {
	case r >= 0x200B && r <= 0x200F: // zero-width space, joiners, LRM/RLM
		return true
	case r >= 0x202A && r <= 0x202E: // bidi embedding & override (RLO/LRO)
		return true
	case r >= 0x2060 && r <= 0x2069: // word joiner & bidi isolates
		return true
	case r == 0xFEFF: // BOM / zero-width no-break space
		return true
	default:
		return false
	}
}
