package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// ProviderType identifies the wire protocol spoken by an upstream provider.
type ProviderType string

const (
	ProviderTypeOpenAI    ProviderType = "openai"
	ProviderTypeOllama    ProviderType = "ollama"
	ProviderTypeAnthropic ProviderType = "anthropic"
	ProviderTypeBedrock   ProviderType = "bedrock"
)

// Config is the top-level OmniGate configuration loaded from YAML.
type Config struct {
	Server    ServerConfig              `yaml:"server"`
	Transport TransportConfig           `yaml:"transport"`
	Providers map[string]ProviderConfig `yaml:"providers"`
	Models    map[string]ModelRoute     `yaml:"models"`
	Tenants   []TenantConfig            `yaml:"tenants"`
}

// ServerConfig configures the inbound HTTP listener.
type ServerConfig struct {
	Addr              string        `yaml:"addr"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	ReadTimeout       time.Duration `yaml:"read_timeout"`
	WriteTimeout      time.Duration `yaml:"write_timeout"`
	IdleTimeout       time.Duration `yaml:"idle_timeout"`
	ShutdownTimeout   time.Duration `yaml:"shutdown_timeout"`
}

// TransportConfig configures the shared upstream *http.Transport.
// Enforces AGENTS.md invariants: MaxIdleConns >= 512, MaxIdleConnsPerHost >= 128,
// IdleConnTimeout > 0 (default 90s), and explicit ResponseHeaderTimeout.
type TransportConfig struct {
	MaxIdleConns          int           `yaml:"max_idle_conns"`
	MaxIdleConnsPerHost   int           `yaml:"max_idle_conns_per_host"`
	MaxConnsPerHost       int           `yaml:"max_conns_per_host"`
	IdleConnTimeout       time.Duration `yaml:"idle_conn_timeout"`
	ResponseHeaderTimeout time.Duration `yaml:"response_header_timeout"`
	DialTimeout           time.Duration `yaml:"dial_timeout"`
	TLSHandshakeTimeout   time.Duration `yaml:"tls_handshake_timeout"`
}

// ProviderConfig defines a single upstream LLM provider instance.
type ProviderConfig struct {
	Type               ProviderType  `yaml:"type"`
	BaseURL            string        `yaml:"base_url"`
	APIKey             string        `yaml:"api_key"`
	AnthropicVersion   string        `yaml:"anthropic_version"`
	AWSRegion          string        `yaml:"aws_region"`
	AWSAccessKeyID     string        `yaml:"aws_access_key_id"`
	AWSSecretAccessKey string        `yaml:"aws_secret_access_key"`
	AWSSessionToken    string        `yaml:"aws_session_token"`
	Timeout            time.Duration `yaml:"timeout"`
}

// ModelRoute maps a virtual model alias to an ordered list of upstream targets.
type ModelRoute struct {
	Targets []RouteTarget `yaml:"targets"`
}

// RouteTarget specifies one concrete provider and model in a virtual alias chain.
type RouteTarget struct {
	Provider    string        `yaml:"provider"`
	Model       string        `yaml:"model"`
	Priority    int           `yaml:"priority"`
	TTFTTimeout time.Duration `yaml:"ttft_timeout"`
}

// TenantConfig defines an API tenant and its rate-limit/tier policy.
type TenantConfig struct {
	ID            string   `yaml:"id"`
	Name          string   `yaml:"name"`
	APIKey        string   `yaml:"api_key"`
	Tier          string   `yaml:"tier"`
	RPMLimit      int      `yaml:"rpm_limit"`
	TPMLimit      int      `yaml:"tpm_limit"`
	AllowedModels []string `yaml:"allowed_models"`
}

var envVarPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)

// ExpandEnv interpolates ${VAR} and ${VAR:-default} expressions using lookup.
func ExpandEnv(raw string, lookup func(string) (string, bool)) string {
	return envVarPattern.ReplaceAllStringFunc(raw, func(match string) string {
		parts := envVarPattern.FindStringSubmatch(match)
		if len(parts) < 2 {
			return match
		}
		key := parts[1]
		hasDefault := strings.Contains(match, ":-")
		defaultVal := ""
		if len(parts) >= 3 {
			defaultVal = parts[2]
		}
		if val, ok := lookup(key); ok && val != "" {
			return val
		}
		if hasDefault {
			return defaultVal
		}
		return ""
	})
}

// Load reads, interpolates environment variables, applies defaults, and strictly validates a YAML config file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}
	return Parse(data, os.LookupEnv)
}

// Parse unmarshals YAML config bytes with environment variable interpolation and validation.
func Parse(data []byte, lookup func(string) (string, bool)) (*Config, error) {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	expanded := ExpandEnv(string(data), lookup)

	dec := yaml.NewDecoder(bytes.NewReader([]byte(expanded)))
	dec.KnownFields(true)

	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse yaml config: %w", err)
	}

	cfg.applyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) applyDefaults() {
	if c.Server.Addr == "" {
		c.Server.Addr = ":8080"
	}
	if c.Server.ReadHeaderTimeout == 0 {
		c.Server.ReadHeaderTimeout = 10 * time.Second
	}
	if c.Server.ReadTimeout == 0 {
		c.Server.ReadTimeout = 60 * time.Second
	}
	if c.Server.IdleTimeout == 0 {
		c.Server.IdleTimeout = 120 * time.Second
	}
	if c.Server.ShutdownTimeout == 0 {
		c.Server.ShutdownTimeout = 15 * time.Second
	}

	if c.Transport.MaxIdleConns == 0 {
		c.Transport.MaxIdleConns = 512
	}
	if c.Transport.MaxIdleConnsPerHost == 0 {
		c.Transport.MaxIdleConnsPerHost = 128
	}
	if c.Transport.IdleConnTimeout == 0 {
		c.Transport.IdleConnTimeout = 90 * time.Second
	}
	if c.Transport.ResponseHeaderTimeout == 0 {
		c.Transport.ResponseHeaderTimeout = 30 * time.Second
	}
	if c.Transport.DialTimeout == 0 {
		c.Transport.DialTimeout = 5 * time.Second
	}
	if c.Transport.TLSHandshakeTimeout == 0 {
		c.Transport.TLSHandshakeTimeout = 10 * time.Second
	}

	for name, p := range c.Providers {
		if p.Type == ProviderTypeAnthropic && p.AnthropicVersion == "" {
			p.AnthropicVersion = "2023-06-01"
		}
		if p.Type == ProviderTypeBedrock && p.AWSRegion == "" {
			p.AWSRegion = "us-east-1"
		}
		if p.Type == ProviderTypeBedrock && p.BaseURL == "" {
			p.BaseURL = fmt.Sprintf("https://bedrock-runtime.%s.amazonaws.com", p.AWSRegion)
		}
		if p.Timeout == 0 {
			p.Timeout = 60 * time.Second
		}
		c.Providers[name] = p
	}

	for alias, route := range c.Models {
		for i := range route.Targets {
			if route.Targets[i].Priority == 0 {
				route.Targets[i].Priority = i + 1
			}
			if route.Targets[i].TTFTTimeout == 0 {
				route.Targets[i].TTFTTimeout = 5 * time.Second
			}
		}
		sort.SliceStable(route.Targets, func(i, j int) bool {
			return route.Targets[i].Priority < route.Targets[j].Priority
		})
		c.Models[alias] = route
	}
}

// Validate enforces all configuration and networking invariants.
func (c *Config) Validate() error {
	var errs []error

	if c.Transport.MaxIdleConns < 512 {
		errs = append(errs, fmt.Errorf("transport.max_idle_conns must be >= 512, got %d", c.Transport.MaxIdleConns))
	}
	if c.Transport.MaxIdleConnsPerHost < 128 {
		errs = append(errs, fmt.Errorf("transport.max_idle_conns_per_host must be >= 128, got %d", c.Transport.MaxIdleConnsPerHost))
	}
	if c.Transport.MaxConnsPerHost < 0 {
		errs = append(errs, fmt.Errorf("transport.max_conns_per_host must be >= 0, got %d", c.Transport.MaxConnsPerHost))
	}
	if c.Transport.IdleConnTimeout <= 0 {
		errs = append(errs, fmt.Errorf("transport.idle_conn_timeout must be > 0, got %s", c.Transport.IdleConnTimeout))
	}
	if c.Transport.ResponseHeaderTimeout <= 0 {
		errs = append(errs, fmt.Errorf("transport.response_header_timeout must be > 0, got %s", c.Transport.ResponseHeaderTimeout))
	}
	if c.Transport.DialTimeout <= 0 {
		errs = append(errs, fmt.Errorf("transport.dial_timeout must be > 0, got %s", c.Transport.DialTimeout))
	}

	if len(c.Providers) == 0 {
		errs = append(errs, errors.New("at least one provider must be configured"))
	}
	for name, p := range c.Providers {
		if strings.TrimSpace(name) == "" {
			errs = append(errs, errors.New("provider name must not be empty"))
		}
		switch p.Type {
		case ProviderTypeOpenAI, ProviderTypeOllama, ProviderTypeAnthropic, ProviderTypeBedrock:
		default:
			errs = append(errs, fmt.Errorf("provider %q has unsupported type %q", name, p.Type))
		}
		if strings.TrimSpace(p.BaseURL) == "" {
			errs = append(errs, fmt.Errorf("provider %q base_url must not be empty", name))
		}
		if p.Timeout <= 0 {
			errs = append(errs, fmt.Errorf("provider %q timeout must be > 0", name))
		}
	}

	if len(c.Models) == 0 {
		errs = append(errs, errors.New("at least one model route must be configured"))
	}
	for alias, route := range c.Models {
		if strings.TrimSpace(alias) == "" {
			errs = append(errs, errors.New("model alias must not be empty"))
		}
		if len(route.Targets) == 0 {
			errs = append(errs, fmt.Errorf("model %q must define at least one target", alias))
		}
		for i, target := range route.Targets {
			if _, ok := c.Providers[target.Provider]; !ok {
				errs = append(errs, fmt.Errorf("model %q target[%d] references unknown provider %q", alias, i, target.Provider))
			}
			if strings.TrimSpace(target.Model) == "" {
				errs = append(errs, fmt.Errorf("model %q target[%d] model name must not be empty", alias, i))
			}
			if target.TTFTTimeout <= 0 {
				errs = append(errs, fmt.Errorf("model %q target[%d] ttft_timeout must be > 0", alias, i))
			}
		}
	}

	seenTenantIDs := make(map[string]struct{}, len(c.Tenants))
	seenAPIKeys := make(map[string]string, len(c.Tenants))
	for i, t := range c.Tenants {
		if strings.TrimSpace(t.ID) == "" {
			errs = append(errs, fmt.Errorf("tenants[%d].id must not be empty", i))
		} else {
			if _, dup := seenTenantIDs[t.ID]; dup {
				errs = append(errs, fmt.Errorf("duplicate tenant id %q", t.ID))
			}
			seenTenantIDs[t.ID] = struct{}{}
		}
		if strings.TrimSpace(t.APIKey) == "" {
			errs = append(errs, fmt.Errorf("tenant %q api_key must not be empty", t.ID))
		} else if existing, dup := seenAPIKeys[t.APIKey]; dup {
			errs = append(errs, fmt.Errorf("tenant %q duplicates api_key already assigned to %q", t.ID, existing))
		} else {
			seenAPIKeys[t.APIKey] = t.ID
		}
		switch t.Tier {
		case "", "free", "pro", "enterprise":
		default:
			errs = append(errs, fmt.Errorf("tenant %q has unsupported tier %q", t.ID, t.Tier))
		}
		if t.RPMLimit < 0 || t.TPMLimit < 0 {
			errs = append(errs, fmt.Errorf("tenant %q rate limits must be >= 0", t.ID))
		}
	}

	return errors.Join(errs...)
}

// FindTenantByAPIKey returns the matching tenant if found.
func (c *Config) FindTenantByAPIKey(apiKey string) (TenantConfig, bool) {
	for _, t := range c.Tenants {
		if t.APIKey == apiKey {
			return t, true
		}
	}
	return TenantConfig{}, false
}
