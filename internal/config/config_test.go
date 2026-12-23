package config

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadGatewayYAML(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "configs", "gateway.yaml")
	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load(%q) failed: %v", cfgPath, err)
	}

	if cfg.Transport.MaxIdleConns < 512 {
		t.Fatalf("expected MaxIdleConns >= 512, got %d", cfg.Transport.MaxIdleConns)
	}
	if cfg.Transport.MaxIdleConnsPerHost < 128 {
		t.Fatalf("expected MaxIdleConnsPerHost >= 128, got %d", cfg.Transport.MaxIdleConnsPerHost)
	}
	if cfg.Transport.IdleConnTimeout != 90*time.Second {
		t.Fatalf("expected IdleConnTimeout 90s, got %s", cfg.Transport.IdleConnTimeout)
	}

	route, ok := cfg.Models["smart-fast"]
	if !ok {
		t.Fatalf("expected smart-fast model route")
	}
	if len(route.Targets) < 2 {
		t.Fatalf("expected >= 2 targets for smart-fast, got %d", len(route.Targets))
	}
	if route.Targets[0].Provider != "openai-primary" {
		t.Fatalf("expected primary provider openai-primary, got %q", route.Targets[0].Provider)
	}

	tenant, ok := cfg.FindTenantByAPIKey("tenant-acme-key")
	if !ok || tenant.ID != "tenant-acme" {
		t.Fatalf("expected tenant-acme lookup to succeed, got %+v ok=%v", tenant, ok)
	}
}

func TestEnvInterpolationAndValidation(t *testing.T) {
	raw := `
providers:
  primary:
    type: openai
    base_url: "${CUSTOM_BASE:-http://127.0.0.1:9000}"
    api_key: "${CUSTOM_KEY}"
models:
  fast:
    targets:
      - provider: primary
        model: gpt-4o-mini
        priority: 2
      - provider: primary
        model: gpt-4o
        priority: 1
tenants:
  - id: t1
    api_key: "key-1"
    tier: pro
`
	env := map[string]string{
		"CUSTOM_KEY": "secret-123",
	}
	cfg, err := Parse([]byte(raw), func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	})
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	p := cfg.Providers["primary"]
	if p.BaseURL != "http://127.0.0.1:9000" {
		t.Fatalf("unexpected default BaseURL: %q", p.BaseURL)
	}
	if p.APIKey != "secret-123" {
		t.Fatalf("unexpected interpolated APIKey: %q", p.APIKey)
	}
	if cfg.Models["fast"].Targets[0].Model != "gpt-4o" {
		t.Fatalf("expected targets sorted by priority, got %+v", cfg.Models["fast"].Targets)
	}
}

func TestValidationRejectsLowTransportLimits(t *testing.T) {
	raw := `
transport:
  max_idle_conns: 100
  max_idle_conns_per_host: 16
providers:
  primary:
    type: openai
    base_url: "http://127.0.0.1:9000"
models:
  fast:
    targets:
      - provider: primary
        model: gpt-4o-mini
`
	_, err := Parse([]byte(raw), nil)
	if err == nil {
		t.Fatal("expected validation error for low transport limits")
	}
	if !strings.Contains(err.Error(), "max_idle_conns") || !strings.Contains(err.Error(), "max_idle_conns_per_host") {
		t.Fatalf("unexpected validation error: %v", err)
	}
}

func TestValidationRequiresRedisForBudgetGuard(t *testing.T) {
	raw := `
guardrails:
  enabled: true
  budget:
    enabled: true
providers:
  primary:
    type: openai
    base_url: "http://127.0.0.1:9000"
models:
  fast:
    targets:
      - provider: primary
        model: gpt-4o-mini
`
	_, err := Parse([]byte(raw), nil)
	if err == nil || !strings.Contains(err.Error(), "redis.addr") {
		t.Fatalf("expected redis.addr validation error when guardrails.budget.enabled=true, got %v", err)
	}
}
