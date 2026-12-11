package finops

import (
	"strings"
	"sync"
)

// DefaultPricingVersion identifies the built-in per-1M token pricing schedule.
const DefaultPricingVersion = "2025-01"

// ModelRate defines USD cost per 1,000,000 input and output tokens.
type ModelRate struct {
	InputPer1M  float64 `json:"input_per_1m"`
	OutputPer1M float64 `json:"output_per_1m"`
}

// PricingRegistry is a thread-safe, versioned per-(provider, model) token pricing registry.
type PricingRegistry struct {
	mu           sync.RWMutex
	version      string
	byPair       map[string]ModelRate // key: lower(provider) + "::" + lower(model)
	byModel      map[string]ModelRate // fallback key: lower(model)
	fallbackRate ModelRate
}

// DefaultPricingRegistry returns a registry pre-populated with standard OpenAI, Anthropic,
// AWS Bedrock, and local Ollama token rates.
func DefaultPricingRegistry() *PricingRegistry {
	r := &PricingRegistry{
		version: DefaultPricingVersion,
		byPair:  make(map[string]ModelRate),
		byModel: make(map[string]ModelRate),
		fallbackRate: ModelRate{
			InputPer1M:  0.50,
			OutputPer1M: 1.50,
		},
	}

	// OpenAI rates (USD per 1M tokens)
	r.Register("openai", "gpt-4o", ModelRate{InputPer1M: 2.50, OutputPer1M: 10.00})
	r.Register("openai", "gpt-4o-mini", ModelRate{InputPer1M: 0.15, OutputPer1M: 0.60})
	r.Register("openai", "gpt-4.1", ModelRate{InputPer1M: 2.00, OutputPer1M: 8.00})
	r.Register("openai", "gpt-4.1-mini", ModelRate{InputPer1M: 0.40, OutputPer1M: 1.60})
	r.Register("openai", "o3-mini", ModelRate{InputPer1M: 1.10, OutputPer1M: 4.40})

	// Anthropic rates (USD per 1M tokens)
	r.Register("anthropic", "claude-3-5-sonnet-20241022", ModelRate{InputPer1M: 3.00, OutputPer1M: 15.00})
	r.Register("anthropic", "claude-3-7-sonnet-20250219", ModelRate{InputPer1M: 3.00, OutputPer1M: 15.00})
	r.Register("anthropic", "claude-3-5-haiku-20241022", ModelRate{InputPer1M: 0.80, OutputPer1M: 4.00})

	// AWS Bedrock rates (USD per 1M tokens)
	r.Register("bedrock", "anthropic.claude-3-5-haiku-20241022-v1:0", ModelRate{InputPer1M: 0.80, OutputPer1M: 4.00})
	r.Register("bedrock", "anthropic.claude-3-5-sonnet-20241022-v2:0", ModelRate{InputPer1M: 3.00, OutputPer1M: 15.00})
	r.Register("bedrock", "amazon.nova-micro-v1:0", ModelRate{InputPer1M: 0.035, OutputPer1M: 0.14})

	// Local Ollama models ($0 API spend)
	r.Register("ollama", "llama3.2", ModelRate{InputPer1M: 0.0, OutputPer1M: 0.0})
	r.Register("ollama", "llama3.1", ModelRate{InputPer1M: 0.0, OutputPer1M: 0.0})
	r.Register("ollama", "qwen2.5", ModelRate{InputPer1M: 0.0, OutputPer1M: 0.0})

	return r
}

// Version returns the active pricing table version identifier.
func (r *PricingRegistry) Version() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.version
}

// Register adds or overrides the per-1M token rate for (provider, model).
func (r *PricingRegistry) Register(provider, model string, rate ModelRate) {
	p := strings.ToLower(strings.TrimSpace(provider))
	m := strings.ToLower(strings.TrimSpace(model))
	r.mu.Lock()
	defer r.mu.Unlock()
	if p != "" && m != "" {
		r.byPair[p+"::"+m] = rate
	}
	if m != "" {
		r.byModel[m] = rate
	}
}

// Lookup resolves the ModelRate for (provider, model), falling back to provider-prefix
// matching (e.g. "openai-primary" -> "openai"), model-only matching, and finally fallbackRate.
func (r *PricingRegistry) Lookup(provider, model string) ModelRate {
	if r == nil {
		return ModelRate{}
	}
	p := strings.ToLower(strings.TrimSpace(provider))
	m := strings.ToLower(strings.TrimSpace(model))

	r.mu.RLock()
	defer r.mu.RUnlock()

	if rate, ok := r.byPair[p+"::"+m]; ok {
		return rate
	}
	// Normalize configured provider names like "openai-primary" or "anthropic-backup".
	for _, canonical := range []string{"openai", "anthropic", "bedrock", "ollama"} {
		if strings.HasPrefix(p, canonical) {
			if rate, ok := r.byPair[canonical+"::"+m]; ok {
				return rate
			}
			if canonical == "ollama" {
				return ModelRate{InputPer1M: 0, OutputPer1M: 0}
			}
		}
	}
	if rate, ok := r.byModel[m]; ok {
		return rate
	}
	return r.fallbackRate
}

// CostUSD calculates exact USD spend for an upstream completion.
func (r *PricingRegistry) CostUSD(provider, model string, inputTokens, outputTokens int) float64 {
	if inputTokens <= 0 && outputTokens <= 0 {
		return 0
	}
	rate := r.Lookup(provider, model)
	in := max(inputTokens, 0)
	out := max(outputTokens, 0)
	return (float64(in)*rate.InputPer1M + float64(out)*rate.OutputPer1M) / 1_000_000.0
}

// CacheSavedUSD calculates exact upstream USD spend avoided by serving a cached completion.
func (r *PricingRegistry) CacheSavedUSD(provider, model string, inputTokens, outputTokens int) float64 {
	return r.CostUSD(provider, model, inputTokens, outputTokens)
}
