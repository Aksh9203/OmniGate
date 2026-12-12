# OmniGate

> **Production LLM infrastructure in pure Go: SSE protocol translation, strict input/output guardrails & DLP, atomic distributed RPM/TPM rate limiting, daily USD budget caps, tenant-isolated `pgvector` HNSW semantic caching, TTFT-aware circuit-breaking failover, and async FinOps telemetry.**

OmniGate is a high-throughput, zero-CGO OpenAI-compatible reverse-proxy gateway built on Go's `net/http`. Point any existing OpenAI SDK client at `http://localhost:8080/v1` and route virtual model aliases (e.g. `smart-fast`) seamlessly across **OpenAI**, **Anthropic**, **AWS Bedrock**, and **Ollama**—with `$0`-spend local chaos testing via its built-in mock upstream server.

> **Full Product & Technical Reference Manual:** See [docs/OMNIGATE_PRODUCT_DOCUMENTATION.md](docs/OMNIGATE_PRODUCT_DOCUMENTATION.md) for the complete architecture specification, wire-protocol translation tables, API & header contract, configuration schema, security invariants, benchmarks, and production operations runbooks.

---

## Architecture

```mermaid
flowchart TD
    Client["Client Apps (OpenAI SDK / curl / k6)"] -->|"POST /v1/chat/completions (JSON or SSE)"| Auth["1. Constant-Time Auth, Model RBAC & Feature Tagging"]
    Auth -->|"403 model_not_allowed"| Client
    Auth --> RL["2. Atomic Redis Lua Dual-Bucket (RPM + TPM) & Daily USD Budget"]
    RL -->|"429 / 402"| Client
    RL --> GuardIn["3. Input Guardrails (Prompt Injection, Luhn PII/Secret DLP, Bounds)"]
    GuardIn -->|"400 guardrail_blocked"| Client
    GuardIn --> L1["4a. L1 Exact Cache (Redis SHA-256)"]
    L1 -->|"HIT-L1 (<1ms, JSON or SSE Replay)"| Client
    L1 -->|"MISS"| L2["4b. L2 Semantic Cache (pgvector HNSW >= 0.95)"]
    L2 -->|"HIT-L2 (Tenant + SystemPrompt Isolated)"| Client
    L2 -->|"MISS"| Router["5. TTFT-Aware Circuit Breaker & Pre-First-Byte Failover Router"]
    Router -->|"Primary"| OpenAI["OpenAI / Ollama (/v1/chat/completions)"]
    Router -->|"Fallback 1 (SSE Translator)"| Anthropic["Anthropic (/v1/messages)"]
    Router -->|"Fallback 2 (EventStream)"| Bedrock["AWS Bedrock (Converse API)"]
    Router --> GuardOut["6. SSE Sliding-Window Output Filter (128-char Lookahead)"]
    GuardOut -->|"Zero-Buffer http.Flusher SSE (or content_filter)"| Client
    GuardOut -.->|"Async Write-Back Pool (untainted only)"| L1
    GuardOut -.->|"Async Write-Back Pool (untainted only)"| L2
    GuardOut -.->|"Buffered Channel (4096)"| FinOps["7. Async FinOps Batch Writer (500ms / 200 rows)"]
    FinOps -->|"pgx.CopyFrom"| Postgres["PostgreSQL 16 + pgvector"]
    GuardOut -.->|"GET /metrics"| Prom["Prometheus + Pre-Provisioned 12-Panel Grafana"]
```

### TTFT-Aware Circuit Breaker State Machine

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN : samples >= min_samples AND\n(error_rate > 30% OR ttft_slo_breach_rate > 50%)
    OPEN --> HALF_OPEN : open_cooldown elapsed (15s)
    HALF_OPEN --> CLOSED : probe_requests (3) consecutive\nfast successes (TTFT <= SLO)
    HALF_OPEN --> OPEN : any probe error OR\nTTFT SLO breach
```

---

## 60-Second Zero-API-Key Quickstart

Run the entire 7-service stack (**OmniGate**, **Primary & Backup Chaos Mock Upstreams**, **Redis 7**, **PostgreSQL 16 + `pgvector`**, **Prometheus**, and **Grafana**) with **zero external LLM API spend**:

### 1. Boot the Full Stack
```bash
docker compose up --build
```
Services started automatically:
- **OmniGate Proxy:** `http://localhost:8080`
- **Primary Mock Upstream (OpenAI):** `http://localhost:9000`
- **Backup Mock Upstream (Anthropic):** `http://localhost:9001`
- **Prometheus:** `http://localhost:9090`
- **Grafana (Pre-Provisioned FinOps & Latency Dashboard):** `http://localhost:3000` (`admin` / `admin`)

### 2. Send a Drop-In OpenAI Request (JSON or Streaming SSE)
```bash
curl -N http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer tenant-acme-key" \
  -H "Content-Type: application/json" \
  -H "X-Feature: checkout-assistant" \
  -H "X-Cache-Mode: semantic" \
  -d '{
    "model": "smart-fast",
    "stream": true,
    "messages": [
      {"role": "system", "content": "You are a concise checkout assistant."},
      {"role": "user", "content": "How do I reset my account password?"}
    ]
  }'
```
Re-send the exact same prompt to observe `X-OmniGate-Cache: HIT-L1`, or send a paraphrase (`"Please tell me how to reset my account password"`) to observe `X-OmniGate-Cache: HIT-L2` + `X-OmniGate-Cache-Similarity` replayed cleanly as OpenAI SSE chunks!

### 3. Trigger a Live Cross-Protocol Chaos Failover (OpenAI → Anthropic)
Inject **100% HTTP 503** and a **2500ms TTFT stall** into the Primary OpenAI mock at runtime:
```bash
curl -X POST http://localhost:9000/admin/chaos \
  -H "Content-Type: application/json" \
  -d '{"error_503_rate": 1.0, "ttft_ms": 2500}'
```
Send another streaming request to `POST /v1/chat/completions` — OmniGate transparently fails over to the **Backup Anthropic** mock, translates Anthropic's SSE state machine (`message_start` → `content_block_delta` → `message_delta` → `message_stop`) back into canonical OpenAI SSE chunks, and responds with `200 OK`, `X-OmniGate-Provider: anthropic-fallback`, and `X-OmniGate-Failover-Count: 1`.

Inspect live gateway telemetry:
```bash
curl http://localhost:8080/admin/circuit-breakers
curl "http://localhost:8080/admin/finops/summary?window=24h"
curl http://localhost:8080/metrics
```
Then open **Grafana** at `http://localhost:3000` → **Dashboards → OmniGate** to view live RPS, proxy overhead percentiles, TTFT by provider, circuit breaker transitions, cache hit savings, and per-tenant/per-feature USD burn rate.

---

## Recorded Benchmarks

Measured locally on **Intel Core Ultra 9 185H** (Windows 11, Go `1.27.4`, pure Go `CGO_ENABLED=0` for benchmarks, zero external API spend):

| Benchmark / Workload | Throughput / Availability | Latency / Cost | Allocations |
| :--- | :--- | :--- | :--- |
| **End-to-End Steady Load** (`BenchmarkGatewayEndToEndSteadyLoad`: full HTTP + Redis Lua RL + L1/L2 Cache + Router + SSE + Prometheus + Async FinOps) | **2,564 req/s** | Proxy Overhead: **p50 = 4.96 ms**, **p95 = 10.75 ms**, **p99 = 14.75 ms** | `586 KB/op` (full HTTP+Redis+SSE) |
| **Anthropic → OpenAI SSE Translation** (`BenchmarkAnthropicSSETranslation`, 53 chunks/stream incl. JSON marshal) | **188,759 chunks/sec** | **280.8 µs/stream** (~5.3 µs/chunk) | `3,290 allocs/stream` |
| **OpenAI SSE Stream Decode** (`BenchmarkOpenAISSEStreamDecode`, 53 chunks/stream) | **210,916 chunks/sec** | **251.3 µs/stream** (~4.7 µs/chunk) | `1,587 allocs/stream` |
| **OpenAI → Anthropic Request Translation** (`BenchmarkAnthropicRequestTranslation`) | **~947,000 req/s** | **1,055 ns/op** | `497 B/op`, `5 allocs/op` |
| **Sliding-Window Circuit Breaker** (`BenchmarkCircuitBreakerAllowRecord`, parallel) | **~9.19M ops/sec** | **108.8 ns/op** | **`0 B/op`, `0 allocs/op`** |
| **Router Streaming Pre-First-Byte Dispatch** (`BenchmarkRouterStreamingPreFirstByte`) | **32.1M chunks/sec** | **685.2 ns/op** | `896 B/op`, `14 allocs/op` |
| **Chaos Failover Availability** (Primary 100% `503` & `2500ms` TTFT > `500ms` SLO → Backup Anthropic) | **100.0% client availability** | Post-trip direct Backup routing: **`<50 ms`** | Zero leaked goroutines/streams |

Reproduce all Go benchmarks in ~10 seconds without `k6`:
```bash
go test -run=^$ -bench=. -benchmem ./internal/provider ./internal/router ./internal/gateway
```
Run the full `k6` load, chaos failover, and concurrent rate-limit burst suite (see [loadtest/README.md](loadtest/README.md)):
```bash
k6 run loadtest/steady_load.js
k6 run loadtest/chaos_failover.js
k6 run loadtest/ratelimit_burst.js
```

---

## Design Decisions & Trade-Offs

### 1. Pre-First-Byte Buffering for SSE Failover (vs. Mid-Stream Drops)
- **Decision:** On `stream: true` requests, `router.Router` guards the upstream attempt with a `ttft_timeout` timer and buffers leading SSE frames until **token #1 arrives** before committing `200 OK` headers to the client. Once token #1 is confirmed, the `ttft_timeout` timer is stopped and chunks stream directly via `http.Flusher` with zero buffering.
- **Why:** In HTTP/SSE, once `200 OK` headers and partial tokens are written to the socket, switching providers mid-sentence produces incoherent output and cannot cleanly return a retry status. Buffering strictly up to token #1 makes `429`, `5xx`, premature EOF, and TTFT-stall failovers **100% invisible** to the client—even across incompatible wire formats (OpenAI → Anthropic).
- **Trade-Off:** Failures *after* token #1 cannot be transparently retried without duplicating text; OmniGate emits a structured SSE error frame + `[DONE]` and closes cleanly while cancelling the upstream context immediately.

### 2. Atomic Redis Lua Dual-Bucket Rate Limiter (vs. `GET`/`SET` or Separate Limiters)
- **Decision:** Both RPM (`rl:{tenant}:rpm`) and TPM (`rl:{tenant}:tpm`) buckets are evaluated, refilled at millisecond granularity, and deducted inside a **single atomic Redis `EVALSHA` Lua script** (`dual_token_bucket.lua`), followed by post-stream token reconciliation (`reconcile_tokens.lua`).
- **Why:** Non-atomic `GET` → check → `SET` leaks burst traffic under high concurrency (race conditions). Evaluating RPM and TPM in two separate calls wastes an RPM token whenever a large prompt is rejected for TPM exhaustion. A single Lua script guarantees **all-or-nothing atomicity** (verified by 50 simultaneous goroutines vs `RPM = 10`: exactly 10 succeed, 40 receive `429`) and Cluster hash-tag colocation (`{tenant}`).
- **Trade-Off:** Pre-request token count must be estimated conservatively (`len(text)/4 + max_tokens_reserve`). Post-completion reconciliation refunds unused reserved tokens (or debits overage, clamped to `[0, capacity]`) asynchronously after flushing `data: [DONE]`.

### 3. Tenant-Isolated `pgvector` HNSW Semantic Cache (`system_prompt_hash` + Temperature Gating)
- **Decision:** Every L1 Redis key and every L2 PostgreSQL `pgvector` HNSW query strictly filters by `(tenant_id, model_alias, system_prompt_hash)` and bypasses caching when `temperature > 0.2`, `X-Cache-Control: no-cache`, or responses contain `tool_calls`.
- **Why:** Semantic similarity across tenants is a severe data-leak vulnerability (Tenant B querying a similar question could receive Tenant A's proprietary completion). Likewise, identical user text under different system prompts (e.g. `"legal advisor"` vs `"marketing bot"`) must never collide. Gating on `temperature <= 0.2` prevents caching creative/stochastic outputs.
- **Trade-Off:** Filtering before/alongside HNSW traversal slightly reduces recall if one tenant has very few rows; the composite `(tenant_id, model_alias, system_prompt_hash, expires_at)` index + HNSW (`m = 16, ef_construction = 64`) keeps lookup fast while maintaining strict isolation.

### 4. Async Channel-Batched FinOps Metering (Zero Hot-Path DB Blocking)
- **Decision:** Request handlers push `UsageEvent` structs non-blockingly onto a `4096`-slot buffered channel drained by a background goroutine that bulk-inserts via `pgx.CopyFrom` every `500ms` or `200` events—with graceful drain on `SIGTERM`.
- **Why:** Synchronous `INSERT` statements per request couple p99 LLM proxy latency to PostgreSQL disk/WAL stalls and exhaust DB connection pools under 2,000+ req/s bursts.
- **Trade-Off:** Under extreme sustained DB outage longer than the `4096`-event buffer, new metering events are dropped with a counter increment rather than stalling live client completions (availability prioritized over telemetry).

### 5. Tuned Shared `*http.Transport` & Context-Propagated Cancellation
- **Decision:** All upstream provider adapters and HTTP embedders share a single tuned `*http.Transport` (`MaxIdleConns >= 512`, `MaxIdleConnsPerHost >= 128`, `IdleConnTimeout: 90s`, explicit `ResponseHeaderTimeout`, `Client.Timeout: 0` for streaming) and never use `http.DefaultClient` or `http.DefaultTransport`—enforced automatically via AST tests (`internal/invariants/invariants_test.go`).
- **Why:** Go's default `MaxIdleConnsPerHost = 2` causes massive TCP/TLS connection churn and ephemeral port exhaustion under concurrent streaming workloads. Propagating `r.Context()` into every upstream request guarantees that mid-stream client disconnects abort upstream generation immediately with zero goroutine leaks.

### 6. Strict Runtime Guardrails, SSE Sliding-Window DLP & Budget Caps
- **Decision:** Every request passes through pure-Go input guardrails (Luhn-validated PII/secret DLP, Unicode-smuggling-aware prompt injection scoring, request bounds, model RBAC, and atomic Redis micro-USD daily budget caps) before cache lookup or upstream dispatch. Streaming outputs pass through a `128`-character sliding lookahead filter before flushing downstream.
- **Why:** Detecting credit cards with Luhn checksums eliminates false positives on order IDs while catching real PII/secrets (`AKIA...`, `sk-...`, `ghp_...`, JWTs, PEM keys) across SSE chunk boundaries. Any triggered guardrail automatically marks the request/response `CacheTainted` so sensitive or redacted payloads never enter L1/L2 caches.
- **Trade-Off:** The `128`-char SSE lookahead window adds a tiny tail buffer (typically 1–2 tokens) while keeping proxy overhead well under the `15 ms` p95 SLO and supporting optional pluggable ML classifiers (`InputPlugin` / `OutputPlugin`).

---

## Endpoints Reference

| Endpoint | Description |
| :--- | :--- |
| `POST /v1/chat/completions` | OpenAI-compatible JSON & SSE streaming completions with virtual model aliases (`smart-fast`, `claude-fast`, `local-fast`) |
| `GET /healthz` | Liveness probe |
| `GET /metrics` | Prometheus metrics (`omnigate_requests_total`, `omnigate_proxy_overhead_seconds`, `omnigate_ttft_seconds`, `omnigate_tokens_total`, `omnigate_cost_usd_total`, `omnigate_cache_savings_usd_total`, `omnigate_failovers_total`, `omnigate_circuit_breaker_state`, `omnigate_ratelimit_rejections_total`, `omnigate_guardrail_triggers_total`, `omnigate_budget_alerts_total`) |
| `GET /admin/circuit-breakers` | Live per-provider circuit state (`CLOSED` / `HALF_OPEN` / `OPEN`), error rate, slow rate, p95 TTFT, and transition count (protected by `security.admin_api_key` when set) |
| `GET /admin/finops/summary?window=24h` | Aggregated USD spend by tenant, feature, and provider, cache savings $, cache hit rate, and failover rate (protected by `security.admin_api_key` when set) |
| `POST /admin/chaos` *(mock-upstream)* | Runtime fault injection (`error_429_rate`, `error_503_rate`, `ttft_ms`, `token_delay_ms`, `tokens_per_response`) |

---

## Repository Layout

```text
omnigate/
├── AGENTS.md                        # Systems & networking invariants
├── Dockerfile                       # Multi-stage distroless build (<20MB static binaries)
├── docker-compose.yml               # Full 7-service stack (OmniGate + Mocks + Redis + pgvector + Prom + Grafana)
├── .github/workflows/ci.yml         # Multi-OS CI (Ubuntu + Windows): vet, -race, govulncheck, bench, docker build
├── configs/gateway.yaml             # Virtual model routes, failover chains, guardrails, cache & tenants
├── cmd/
│   ├── omnigate/main.go             # Main high-throughput gateway binary
│   └── mock-upstream/main.go        # Chaos-injectable mock OpenAI + Anthropic SSE server
├── docs/
│   └── OMNIGATE_PRODUCT_DOCUMENTATION.md # Full product & technical reference manual
├── internal/
│   ├── config/                      # Strict YAML loader, env interpolation & invariant validation
│   ├── openai/                      # Canonical OpenAI request/response/SSE structs (unknown-field safe)
│   ├── provider/                    # Tuned transport + OpenAI/Ollama, Anthropic SSE translator & Bedrock adapters
│   ├── router/                      # Sliding-window TTFT circuit breaker & pre-first-byte failover router
│   ├── ratelimit/                   # Atomic Redis Lua dual-bucket (RPM + TPM) & post-stream reconciliation
│   ├── guardrails/                  # Luhn PII/secret DLP, prompt injection, SSE output filter & daily USD budgets
│   ├── invariants/                  # go/ast architectural invariant tests enforced in CI
│   ├── cache/                       # L1 Redis exact + L2 pgvector HNSW semantic cache + SSE replay
│   ├── finops/                      # Versioned pricing registry & async batched Postgres usage_ledger
│   ├── metrics/                     # Prometheus collectors (11 families) & /metrics handler
│   ├── gateway/                     # HTTP proxy handler, RBAC/admin auth & full E2E integration tests
│   └── mockupstream/                # Reusable chaos mock server package
├── deploy/
│   ├── prometheus.yml
│   └── grafana/                     # Pre-provisioned datasource & 12-panel FinOps/latency/guardrails dashboard
└── loadtest/                        # k6 steady load, 3-stage chaos failover & 50-VU rate-limit burst scripts
```

---

## Local Development & Verification

```bash
# Pure-Go zero-CGO builds
CGO_ENABLED=0 go build ./cmd/omnigate ./cmd/mock-upstream

# Static analysis & full race-detector test suite (zero external Docker/API keys required)
go vet ./...
go test -race ./...
```

## License

See [LICENSE](LICENSE).
