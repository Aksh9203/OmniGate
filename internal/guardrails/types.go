package guardrails

import (
	"context"

	"github.com/Aksh9203/omnigate/internal/openai"
)

// Action defines how a guardrail reacts to a matched finding.
type Action string

const (
	ActionAllow  Action = "allow"
	ActionAudit  Action = "audit"
	ActionRedact Action = "redact"
	ActionBlock  Action = "block"
)

// Direction indicates whether a guardrail ran on client input or upstream LLM output.
type Direction string

const (
	DirectionInput  Direction = "input"
	DirectionOutput Direction = "output"
)

// Finding describes a single triggered guardrail rule.
type Finding struct {
	Rule      string    `json:"rule"`
	Category  string    `json:"category"`
	Direction Direction `json:"direction"`
	Action    Action    `json:"action"`
	Score     float64   `json:"score,omitempty"`
	Detail    string    `json:"detail,omitempty"`
}

// EvalResult summarizes the outcome of running all configured guardrails on a payload.
type EvalResult struct {
	Blocked      bool      `json:"blocked"`
	Redacted     bool      `json:"redacted"`
	CacheTainted bool      `json:"cache_tainted"`
	BlockReason  string    `json:"block_reason,omitempty"`
	Findings     []Finding `json:"findings,omitempty"`
}

// InputPlugin allows plugging optional external or ML classifiers (e.g., Llama Guard,
// OpenAI Moderation, local Ollama classifier) into the input guardrail chain.
type InputPlugin interface {
	Name() string
	EvaluateInput(ctx context.Context, req *openai.ChatCompletionRequest) (EvalResult, error)
}

// OutputPlugin allows plugging optional external classifiers into the output guardrail chain.
type OutputPlugin interface {
	Name() string
	EvaluateOutput(ctx context.Context, text string) (EvalResult, error)
}
