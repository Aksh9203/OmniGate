package guardrails

import (
	"fmt"
	"regexp"
	"strings"
)

var (
	pemBeginRe = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----`)
	pemEndRe   = regexp.MustCompile(`-----END [A-Z0-9 ]*PRIVATE KEY-----`)
)

type dlpRule struct {
	name         string
	category     string
	placeholder  string
	isSecret     bool
	pattern      *regexp.Regexp
	validator    func(match string) bool
	spanResolver func(match string) (start, end int, ok bool)
}

var defaultDLPRules = []dlpRule{
	// High-confidence Secrets & Credentials
	{
		name:        "secret_pem_private_key",
		category:    "secret",
		placeholder: "REDACTED_PRIVATE_KEY",
		isSecret:    true,
		pattern:     regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|$)`),
	},
	{
		name:        "secret_aws_access_key",
		category:    "secret",
		placeholder: "REDACTED_AWS_KEY",
		isSecret:    true,
		pattern:     regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`),
	},
	{
		name:        "secret_github_token",
		category:    "secret",
		placeholder: "REDACTED_GITHUB_TOKEN",
		isSecret:    true,
		pattern:     regexp.MustCompile(`\b(?:ghp_[A-Za-z0-9]{36}|github_pat_[A-Za-z0-9_]{20,})\b`),
	},
	{
		name:        "secret_api_key",
		category:    "secret",
		placeholder: "REDACTED_API_KEY",
		isSecret:    true,
		pattern:     regexp.MustCompile(`\b(?:sk-ant-[A-Za-z0-9_-]{20,}|sk-proj-[A-Za-z0-9_-]{20,}|sk-[A-Za-z0-9_-]{24,})\b`),
	},
	{
		name:        "secret_jwt",
		category:    "secret",
		placeholder: "REDACTED_JWT",
		isSecret:    true,
		pattern:     regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b`),
	},

	// High-precision PII
	{
		name:         "pii_credit_card",
		category:     "pii",
		placeholder:  "REDACTED_CREDIT_CARD",
		isSecret:     false,
		pattern:      regexp.MustCompile(`\b(?:\d[ -]*?){13,19}\b`),
		spanResolver: resolveCreditCardSpan,
	},
	{
		name:        "pii_ssn",
		category:    "pii",
		placeholder: "REDACTED_SSN",
		isSecret:    false,
		pattern:     regexp.MustCompile(`\b(\d{3})-(\d{2})-(\d{4})\b`),
		validator:   validSSN,
	},
	{
		name:        "pii_email",
		category:    "pii",
		placeholder: "REDACTED_EMAIL",
		isSecret:    false,
		pattern:     regexp.MustCompile(`\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b`),
	},
	{
		name:        "pii_phone",
		category:    "pii",
		placeholder: "REDACTED_PHONE",
		isSecret:    false,
		pattern:     regexp.MustCompile(`(?:\+?1[-.\s]?)?\(?\b[2-9]\d{2}\)?[-.\s][2-9]\d{2}[-.\s]\d{4}\b`),
	},
}

// DLPScanner scans text for PII and leaked credentials with Luhn credit-card validation.
type DLPScanner struct {
	piiAction    Action
	secretAction Action
	rules        []dlpRule
}

// NewDLPScanner constructs a pure-Go DLP scanner.
func NewDLPScanner(piiAction, secretAction Action) *DLPScanner {
	if piiAction == "" {
		piiAction = ActionRedact
	}
	if secretAction == "" {
		secretAction = ActionBlock
	}
	return &DLPScanner{
		piiAction:    piiAction,
		secretAction: secretAction,
		rules:        defaultDLPRules,
	}
}

// Scan inspects text and applies configured redact/block/audit actions.
func (s *DLPScanner) Scan(text string, dir Direction) (string, EvalResult) {
	if s == nil || text == "" {
		return text, EvalResult{}
	}

	var res EvalResult
	out := text
	counters := make(map[string]int)

	for _, rule := range s.rules {
		act := s.piiAction
		if rule.isSecret {
			act = s.secretAction
		}

		// On output, prefer redacting secrets over breaking an active stream unless explicitly configured.
		// (Caller can configure SecretAction="block" to hard-terminate with content_filter.)
		matches := rule.pattern.FindAllStringIndex(out, -1)
		if len(matches) == 0 {
			continue
		}

		// Filter/narrow candidates via spanResolver or validator (e.g., Luhn checksum for credit cards).
		validSpans := s.validRuleSpans(rule, out, matches)
		if len(validSpans) == 0 {
			continue
		}

		res.CacheTainted = true
		res.Findings = append(res.Findings, Finding{
			Rule:      rule.name,
			Category:  rule.category,
			Direction: dir,
			Action:    act,
			Score:     1.0,
			Detail:    fmt.Sprintf("matched %d occurrence(s)", len(validSpans)),
		})

		switch act {
		case ActionBlock:
			res.Blocked = true
			if res.BlockReason == "" {
				res.BlockReason = fmt.Sprintf("guardrail %s blocked (%s)", dir, rule.name)
			}
			return text, res

		case ActionRedact:
			var sb strings.Builder
			sb.Grow(len(out))
			last := 0
			for _, span := range validSpans {
				sb.WriteString(out[last:span[0]])
				counters[rule.placeholder]++
				fmt.Fprintf(&sb, "[%s_%d]", rule.placeholder, counters[rule.placeholder])
				last = span[1]
			}
			sb.WriteString(out[last:])
			out = sb.String()
			res.Redacted = true
		}
	}

	return out, res
}

func (s *DLPScanner) validRuleSpans(rule dlpRule, text string, matches [][]int) [][2]int {
	validSpans := make([][2]int, 0, len(matches))
	for _, span := range matches {
		candidate := text[span[0]:span[1]]
		if rule.spanResolver != nil {
			subStart, subEnd, ok := rule.spanResolver(candidate)
			if !ok {
				continue
			}
			validSpans = append(validSpans, [2]int{span[0] + subStart, span[0] + subEnd})
			continue
		}
		if rule.validator != nil && !rule.validator(candidate) {
			continue
		}
		validSpans = append(validSpans, [2]int{span[0], span[1]})
	}
	return validSpans
}

// candidateSpans returns byte ranges of all DLP matches in text without mutating it.
func (s *DLPScanner) candidateSpans(text string) [][2]int {
	if s == nil || text == "" {
		return nil
	}
	var spans [][2]int
	for _, rule := range s.rules {
		matches := rule.pattern.FindAllStringIndex(text, -1)
		if len(matches) == 0 {
			continue
		}
		spans = append(spans, s.validRuleSpans(rule, text, matches)...)
	}
	return spans
}

// resolveCreditCardSpan validates candidate directly with Luhn, and if an adjacent numeric
// field (such as expiry "05/28" or CVV "123") caused the greedy regex to over-consume digits,
// falls back to the longest Luhn-valid separator-delimited digit-group sub-span (13..19 digits).
func resolveCreditCardSpan(candidate string) (int, int, bool) {
	if validCreditCardLuhn(candidate) {
		return 0, len(candidate), true
	}

	type group struct {
		start  int
		end    int
		digits int
	}
	var groups []group
	for i := 0; i < len(candidate); {
		if candidate[i] < '0' || candidate[i] > '9' {
			i++
			continue
		}
		start := i
		for i < len(candidate) && candidate[i] >= '0' && candidate[i] <= '9' {
			i++
		}
		groups = append(groups, group{start: start, end: i, digits: i - start})
	}
	if len(groups) < 2 {
		return 0, 0, false
	}

	bestStart, bestEnd, bestDigits := 0, 0, 0
	for i := 0; i < len(groups); i++ {
		dCount := 0
		for j := i; j < len(groups); j++ {
			dCount += groups[j].digits
			if dCount > 19 {
				break
			}
			if dCount < 13 || dCount <= bestDigits {
				continue
			}
			sub := candidate[groups[i].start:groups[j].end]
			if validCreditCardLuhn(sub) {
				bestStart = groups[i].start
				bestEnd = groups[j].end
				bestDigits = dCount
			}
		}
	}
	if bestDigits >= 13 {
		return bestStart, bestEnd, true
	}
	return 0, 0, false
}

// validCreditCardLuhn validates 13..19 digit card numbers using the Luhn checksum.
func validCreditCardLuhn(candidate string) bool {
	var digits [19]int
	n := 0
	for i := 0; i < len(candidate); i++ {
		c := candidate[i]
		if c >= '0' && c <= '9' {
			if n >= 19 {
				return false
			}
			digits[n] = int(c - '0')
			n++
		} else if c != ' ' && c != '-' {
			return false
		}
	}
	if n < 13 || n > 19 {
		return false
	}
	// Reject all-zeros or trivial repeated digits (e.g., 0000000000000000).
	allSame := true
	for i := 1; i < n; i++ {
		if digits[i] != digits[0] {
			allSame = false
			break
		}
	}
	if allSame {
		return false
	}

	sum := 0
	double := false
	for i := n - 1; i >= 0; i-- {
		d := digits[i]
		if double {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
		double = !double
	}
	return sum%10 == 0
}

// validSSN rejects SSA-invalid area/group/serial combinations (000, 666, 9xx, 00, 0000).
func validSSN(candidate string) bool {
	parts := strings.Split(candidate, "-")
	if len(parts) != 3 {
		return false
	}
	area, group, serial := parts[0], parts[1], parts[2]
	if area == "000" || area == "666" || strings.HasPrefix(area, "9") {
		return false
	}
	if group == "00" || serial == "0000" {
		return false
	}
	return true
}
