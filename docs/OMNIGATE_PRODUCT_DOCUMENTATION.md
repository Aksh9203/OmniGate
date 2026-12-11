# OmniGate — Product & Technical Reference Manual

| Document Metadata | Value |
| :--- | :--- |
| **Product Name** | **OmniGate** |
| **Category** | Multi-Provider LLM Reverse-Proxy Gateway & AI Infrastructure Control Plane |
| **Version** | `v1.0.0` (Pricing Registry `2025-01`) |
| **Runtime & Packaging** | Pure Go (`1.23+`, zero CGO), Distroless Static Container (`<20 MB`) |
| **Repository** | `github.com/Aksh9203/omnigate` |
| **Audience** | Engineering Leadership, Platform & SRE Teams, Application Developers, Security & FinOps Teams |

---

## Table of Contents

1. [Executive Summary & Product Vision](#1-executive-summary--product-vision)
2. [System Architecture & Request Lifecycle](#2-system-architecture--request-lifecycle)
3. [Core Capabilities & Technical Deep Dive](#3-core-capabilities--technical-deep-dive)
   - [3.1 Virtual Model Routing & Wire-Protocol Translation](#31-virtual-model-routing--wire-protocol-translation)
   - [3.2 TTFT-Aware Circuit Breaker & Pre-First-Byte Failover](#32-ttft-aware-circuit-breaker--pre-first-byte-failover)
   - [3.3 Atomic Distributed Dual-Bucket Rate Limiter (RPM + TPM)](#33-atomic-distributed-dual-bucket-rate-limiter-rpm--tpm)
   - [3.4 Tenant-Isolated Two-Tier Response Cache (Redis L1 + pgvector HNSW L2)](#34-tenant-isolated-two-tier-response-cache-redis-l1--pgvector-hnsw-l2)
   - [3.5 Zero-Overhead Async FinOps Metering Pipeline](#35-zero-overhead-async-finops-metering-pipeline)
   - [3.6 Observability, Prometheus Telemetry & Grafana Dashboard](#36-observability-prometheus-telemetry--grafana-dashboard)
4. [Developer Integration & API Reference](#4-developer-integration--api-reference)
5. [Configuration Reference (`configs/gateway.yaml`)](#5-configuration-reference-configsgatewayyaml)
6. [Security, Multi-Tenancy & Systems Invariants](#6-security-multi-tenancy--systems-invariants)
7. [Performance Benchmarks & Chaos Verification](#7-performance-benchmarks--chaos-verification)
8. [Deployment, Scaling & Operations Runbooks](#8-deployment-scaling--operations-runbooks)
9. [Codebase Architecture & Module Map](#9-codebase-architecture--module-map)

---

## 1. Executive Summary & Product Vision

### 1.1 The Production LLM Infrastructure Problem

Teams moving Large Language Models from prototypes into customer-facing production services rapidly hit five structural failure modes when application code calls upstream LLM APIs directly:

1. **Provider Outages & Tail-Latency Stalls:** Upstream providers experience periodic `429` rate-limit storms, `503` overload errors, and silent Time-To-First-Token (TTFT) stalls that hang user interfaces for 10–30 seconds.
2. **Protocol Lock-In:** Switching from OpenAI to Anthropic Messages API or AWS Bedrock Converse requires rewriting request schemas, streaming SSE parsers, stop-reason mappers, and token accounting across every calling service.
3. **Runaway & Unattributed AI Spend:** Without per-tenant/per-feature token metering and response caching, repetitive traffic burns budget unpredictably with no chargeback visibility across business features.
4. **Coarse or Racy Rate Limiting:** Application-level or naive `GET/SET` Redis counters fail under burst concurrency and cannot atomically enforce both **Requests Per Minute (RPM)** and **Tokens Per Minute (TPM)**.
5. **Cross-Tenant Data Leakage in Semantic Caches:** Naive semantic caches store embeddings in a shared vector space, risking catastrophic disclosure of Tenant A's proprietary response to Tenant B.

### 1.2 What OmniGate Delivers

**OmniGate** is a single-binary, high-throughput Go reverse-proxy gateway that sits transparently between client applications and upstream LLM providers. Any application using the official OpenAI SDK points its `base_url` to OmniGate and gains enterprise reliability, cost control, and observability with **zero application code rewrites**.

| Pillar | Capability | Key Guarantee |
| :--- | :--- | :--- |
| **Compatibility** | Canonical OpenAI `/v1/chat/completions` (JSON + SSE) | Preserves unknown JSON fields (`tools`, `seed`, `response_format`, etc.) cleanly across round-trips. |
| **Multi-Provider Translation** | OpenAI, Ollama, Anthropic Messages, AWS Bedrock Converse | Transparent cross-protocol request & streaming SSE translation (including Anthropic `message_start` + `message_delta` usage merging). |
| **Resilience** | Sliding-window TTFT Circuit Breaker + Pre-First-Byte Failover | Zero client-visible errors on `429`/`5xx`/TTFT stalls before token #1; automatic `HALF_OPEN` probe recovery. |
| **Quota Governance** | Single-`EVALSHA` Redis Lua Dual-Bucket (RPM + TPM) | All-or-nothing atomicity (TPM rejection never wastes RPM) + post-stream token reconciliation. |
| **Cost Reduction** | Two-Tier Cache: L1 Redis Exact + L2 `pgvector` HNSW Semantic | Strict `(tenant_id, model_alias, system_prompt_hash)` isolation + spec-valid SSE stream replay. |
| **FinOps & Telemetry** | Async batched Postgres ledger + Prometheus + Grafana | Zero hot-path DB blocking (`4096`-slot channel, `pgx.CopyFrom` batches) + 9 Prometheus metric families + 10-panel dashboard. |
| **Zero-Cost Testing** | Built-in Chaos Mock Upstream (`cmd/mock-upstream`) | Full load, failover, and rate-limit verification locally with **`$0` external API spend**. |

### 1.3 Target Personas

- **Application & Product Engineers:** Integrate once with the standard OpenAI SDK, reference logical aliases like `smart-fast`, tag requests with `X-Feature`, and let OmniGate handle failover, caching, and streaming.
- **Platform & Infrastructure Engineers:** Manage provider endpoints, failover priority chains, tenant quotas, and connection pools declaratively in a single strictly validated YAML file (`configs/gateway.yaml`).
- **Site Reliability Engineers (SREs):** Monitor proxy overhead p50/p95/p99, TTFT SLOs, circuit breaker states, and failover transitions via `/metrics`, `/admin/circuit-breakers`, and pre-provisioned Grafana dashboards.
- **FinOps & Engineering Leadership:** Track real-time USD spend and cache savings by tenant, product feature, and provider via `/admin/finops/summary` and durable PostgreSQL `usage_ledger` records.

---

## 2. System Architecture & Request Lifecycle

### 2.1 High-Level Architecture

OmniGate separates the **low-latency stateless proxy plane** from the **stateful data plane** (Redis 7 + PostgreSQL 16 with `pgvector`) and the **observability plane** (Prometheus + Grafana), enabling linear horizontal scaling of gateway replicas behind any Layer-4/Layer-7 load balancer.

```mermaid
flowchart TD
    Client["Client Apps (OpenAI SDK / curl / k6)"] -->|"POST /v1/chat/completions"| GW

    subgraph GW["OmniGate Gateway (Stateless Go Binary)"]
        direction TB
        Auth["1. Tenant Auth & Context (API Key, Tier, X-Feature)"]
        RL["2. Atomic Dual-Bucket Rate Limiter (Redis Lua RPM + TPM)"]
        Cache["3. Two-Tier Response Cache (L1 Exact -> L2 Semantic)"]
        Router["4. TTFT-Aware Circuit Breaker & Pre-First-Byte Failover Router"]
        Trans["5. Protocol & SSE Stream Translator (http.Flusher + Cancel Guard)"]
        FinOps["6. Async FinOps Pipeline (4096 Channel -> Batch Writer)"]
        Prom["7. Prometheus Collector (/metrics)"]

        Auth --> RL --> Cache --> Router --> Trans
        Trans -.->|"Async Write-Back Pool"| Cache
        Trans -.->|"Non-Blocking Push"| FinOps
        Trans -.->|"Counters / Histograms"| Prom
    end

    subgraph Data["Data Plane"]
        Redis["Redis 7\n(Lua RPM/TPM + L1 Exact Cache)"]
        PG["PostgreSQL 16 + pgvector\n(HNSW L2 Semantic Cache + usage_ledger)"]
    end

    subgraph Upstreams["Upstream LLM Providers (Shared Tuned http.Transport)"]
        OAI["OpenAI / Ollama\n(/v1/chat/completions)"]
        Anth["Anthropic\n(/v1/messages SSE)"]
        Bedrock["AWS Bedrock\n(Converse + EventStream)"]
        Mock["Chaos Mock Upstream\n(Local $0 Testing)"]
    end

    subgraph Obs["Observability Plane"]
        Prometheus["Prometheus (5s Scrape)"]
        Grafana["Grafana (10-Panel Dashboard)"]
        Prometheus --> Grafana
    end

    RL <-->|"Single EVALSHA"| Redis
    Cache <-->|"L1 Get/Set"| Redis
    Cache <-->|"L2 HNSW Cosine"| PG
    FinOps -->|"pgx.CopyFrom Batches"| PG
    Trans --> OAI
    Trans --> Anth
    Trans --> Bedrock
    Trans --> Mock
    Prom --> Prometheus
```

### 2.2 End-to-End Request Lifecycle

```mermaid
sequenceDiagram
    autonumber
    actor Client as Client (OpenAI SDK)
    participant GW as OmniGate Proxy
    participant Redis as Redis 7 (Lua + L1)
    participant PG as Postgres + pgvector (L2 + Ledger)
    participant P1 as Primary (OpenAI)
    participant P2 as Fallback (Anthropic)

    Client->>GW: POST /v1/chat/completions (Bearer key, X-Feature, stream:true)
    GW->>GW: Authenticate tenant & estimate prompt+output tokens
    GW->>Redis: EVALSHA dual_token_bucket.lua (RPM + TPM atomic check)
    alt Quota Exceeded
        Redis-->>GW: {allowed:0, retry_after_ms, limit_type}
        GW-->>Client: 429 Too Many Requests + Retry-After + X-RateLimit-*
    end

    GW->>Redis: L1 Exact Lookup (tenant + model + system_prompt_hash + msg_hash)
    alt L1 Hit
        Redis-->>GW: Cached completion JSON
        GW->>Redis: EVALSHA reconcile_tokens.lua (actual=0 refund)
        GW-->>Client: 200 OK SSE Replay (X-OmniGate-Cache: HIT-L1) + [DONE]
    else L1 Miss
        GW->>PG: L2 HNSW Cosine Search (WHERE tenant_id & system_prompt_hash)
        alt L2 Hit (similarity >= 0.95)
            PG-->>GW: Cached completion + similarity
            GW->>Redis: Async L1 backfill + TPM refund (actual=0)
            GW-->>Client: 200 OK SSE Replay (X-OmniGate-Cache: HIT-L2) + [DONE]
        else Cache Miss
            GW->>P1: Start stream with ttft_timeout guard (pre-first-byte buffer)
            alt Primary 503 / 429 / TTFT Timeout
                P1--xGW: 503 / Timeout -> cancel P1 ctx & record CB failure
                GW->>P2: Translate request -> POST /v1/messages (stream:true)
                P2-->>GW: message_start + first content_block_delta (TTFT OK)
                GW-->>Client: 200 OK SSE Headers (X-OmniGate-Failover-Count: 1)
                loop Remaining Tokens
                    P2-->>GW: Anthropic SSE delta
                    GW-->>Client: Translated OpenAI SSE chunk (http.Flusher)
                end
                P2-->>GW: message_delta (output_tokens) + message_stop
                GW-->>Client: Final OpenAI usage chunk + data: [DONE]
            end
            GW--)Redis: Async L1 write-back + reconcile_tokens.lua (actual usage)
            GW--)PG: Async L2 vector write-back + UsageEvent -> 4096 channel
        end
    end
```

---

## 3. Core Capabilities & Technical Deep Dive

### 3.1 Virtual Model Routing & Wire-Protocol Translation

Applications target logical model aliases (`smart-fast`, `claude-fast`, `local-fast`) rather than hard-coding provider-specific model IDs. Each alias resolves to a priority-ordered failover chain of concrete `(provider, model, ttft_timeout)` targets.

#### Supported Provider Adapters (`internal/provider/`)

| Provider Type | Wire Endpoint | Auth Mechanism | Streaming Format | Notable Capabilities |
| :--- | :--- | :--- | :--- | :--- |
| **`openai`** | `POST /v1/chat/completions` | `Authorization: Bearer <key>` | OpenAI SSE (`data: {...}`) | Auto-injects `stream_options: {"include_usage": true}` on streams so exact token metering is always available. |
| **`ollama`** | `POST /v1/chat/completions` | Optional Bearer token | OpenAI-compatible SSE | Zero-cost local model execution (`$0.00/1M` pricing). |
| **`anthropic`** | `POST /v1/messages` | `x-api-key` + `anthropic-version` | Anthropic Messages SSE | Full request translation (system message hoisting, `max_tokens` defaulting, `stop` → `stop_sequences`) + stateful SSE translator. |
| **`bedrock`** | `POST /model/{id}/converse` & `/converse-stream` | Pure-Go **AWS SigV4** (or Bearer for mocks) | AWS EventStream binary framing | Pure-Go binary EventStream frame decoder (`messageStart`, `contentBlockDelta`, `messageStop`, `metadata`) with zero AWS SDK bloat. |

#### Anthropic Messages → OpenAI SSE State Machine (`internal/provider/anthropic.go`)

Anthropic reports `input_tokens` at the **start** of the stream (`message_start`) and `output_tokens` at the **end** (`message_delta`), whereas OpenAI expects a combined final usage chunk immediately before `data: [DONE]`. OmniGate's `AnthropicStreamTranslator` bridges the two protocols cleanly:

| Anthropic SSE Event | Internal State Action | Emitted OpenAI SSE Chunk |
| :--- | :--- | :--- |
| `message_start` | Captures `id`, `model`, `input_tokens` | `choices[0].delta = {"role":"assistant","content":""}` |
| `content_block_start` / `stop` / `ping` | Ignored gracefully | *(none)* |
| `content_block_delta` (`text_delta`) | Records **TTFT** on first non-empty token | `choices[0].delta = {"content":"<text>"}` |
| `message_delta` | Captures `output_tokens` & maps `stop_reason` (`end_turn`/`stop_sequence` → `stop`, `max_tokens` → `length`, `tool_use` → `tool_calls`) | `choices[0].finish_reason = "<mapped>"` |
| `message_stop` | Combines `prompt_tokens = input_tokens`, `completion_tokens = output_tokens`, `total_tokens = input + output` | Final usage chunk (`choices: []`, `usage: {...}`) followed by `data: [DONE]` |
| `error` | Closes upstream body immediately | Propagated as structured upstream error |

---

### 3.2 TTFT-Aware Circuit Breaker & Pre-First-Byte Failover

Traditional reverse proxies only trip circuit breakers on HTTP `5xx` responses. For LLMs, a provider that returns `200 OK` headers and then hangs for 10 seconds before emitting token #1 is just as destructive to user experience as a hard `503`.

#### Sliding-Window Circuit Breaker (`internal/router/circuitbreaker.go`)

- **Data Structure:** Fixed-size time-bucketed ring buffer (default `window: 30s`, `bucket_duration: 1s` → 30 buckets) with lazy O(1) expiration on read/write and **zero background timer goroutines**.
- **Hot-Path Allocation Profile:** `evaluateTripLocked` uses `aggregateCountsLocked`, running in **108.8 ns/op with 0 B/op and 0 allocs/op** under 22-core parallel contention.
- **Tripping Conditions (`CLOSED → OPEN`):** Evaluated once active window samples `>= min_samples` (default `5`), tripping if **either**:
  - `error_rate > max_error_rate` (default `0.30` — covers `429`, `5xx`, transport errors, TTFT timeouts, premature stream EOF), **OR**
  - `slow_rate > max_slow_rate` (default `0.50` — requests where `TTFT > ttft_slo`, default `1500ms`), even with **0% HTTP errors**.
- **Recovery (`OPEN → HALF_OPEN → CLOSED`):**
  - After `open_cooldown` (default `15s`), the next `Allow()` transitions to `HALF_OPEN` and permits up to `probe_requests` (default `3`) bounded probes.
  - Consecutive fast probe successes (`TTFT <= ttft_slo`) reset sliding buckets and close the circuit.
  - Any probe error **or** TTFT SLO breach re-opens the circuit immediately.
  - If a downstream client cancels mid-probe, `CancelProbe()` releases the probe slot so client disconnects never wedge recovery or poison provider health.
- **All-Open Fallback:** If every provider in a virtual model's chain is `OPEN`, OmniGate probes the **least-recently-failed** provider (`LastFailureAt()` oldest) rather than dead-ending traffic indefinitely.

#### Pre-First-Byte SSE Buffering (`internal/router/router.go`)

1. For each streaming attempt, OmniGate derives `attemptCtx, cancelAttempt := context.WithCancel(parentCtx)` and arms a `time.AfterFunc(target.TTFTTimeout, ...)` timer.
2. Leading metadata chunks (such as role frames) are buffered in memory while awaiting the first content or tool-call token (`chunk.HasContentToken()`).
3. **If token #1 arrives before `ttft_timeout`:** The timer is immediately stopped (so long healthy streams are **never** killed by `ttft_timeout`), TTFT is recorded on the circuit breaker, `200 OK` headers are written to the client, buffered chunks are flushed, and all subsequent tokens stream directly via `http.Flusher`.
4. **If upstream returns `429`/`5xx`, closes prematurely, or hits `ttft_timeout` before token #1:** `cancelAttempt()` aborts the upstream HTTP request immediately, the failure is recorded on the primary breaker, and the router seamlessly executes the next healthy target in the alias chain—even across protocols.
5. **Non-Retryable Client Errors:** HTTP `400`/`401`/`403`/`404` errors and downstream client cancellations (`r.Context().Err() != nil`) are **never** retried and **never** penalize provider circuit breakers.

---

### 3.3 Atomic Distributed Dual-Bucket Rate Limiter (RPM + TPM)

OmniGate enforces per-tenant **Requests Per Minute (RPM)** and **Tokens Per Minute (TPM)** limits across all stateless gateway instances using two embedded Redis Lua scripts (`internal/ratelimit/`).

#### Script 1: `dual_token_bucket.lua` (Pre-Request Check & Deduct)
- **Keys:** `rl:{tenant_id}:rpm` and `rl:{tenant_id}:tpm` (Redis Cluster hash-tag `{tenant_id}` guarantees same-slot colocation).
- **Smooth Millisecond Refill:** Both buckets refill proportionally on every call:
  $$\text{tokens}_{\text{refilled}} = \min\Big(\text{capacity},\; \text{tokens}_{\text{prev}} + (\text{now\_ms} - \text{last\_refill\_ms}) \times \frac{\text{capacity}}{60000}\Big)$$
- **All-or-Nothing Atomicity:** Checks **both** `rpm_tokens >= 1` and `tpm_tokens >= estimated_tokens` *before* mutating either key. If TPM fails, zero RPM tokens are deducted (and vice versa).
- **Return Tuple:** `{allowed (0|1), remaining_rpm, remaining_tpm, retry_after_ms, limit_type ("rpm"|"tpm"|"")}` in a single `EVALSHA` round-trip.

#### Token Estimation & Post-Stream Reconciliation (`reconcile_tokens.lua`)
- **Pre-Request Reservation (`TokenEstimator`):** Deterministically reserves `sum(len(message_text))/4 + effective_max_tokens` (falling back to `default_max_tokens_reserve: 256` when `max_tokens` is omitted).
- **Post-Completion Adjustment:** After returning JSON or flushing `data: [DONE]\n\n` on SSE streams, OmniGate executes `reconcile_tokens.lua` with `delta = actual_tokens - estimated_tokens`:
  - If `actual < estimated` (typical), unused reserved tokens are **refunded** to the tenant's TPM bucket.
  - If `actual > estimated`, the overage is **debited** cleanly.
  - On cache hits (`HIT-L1` / `HIT-L2`) or failed upstream calls, `actual = 0` refunds the entire token reservation.
  - Result is clamped cleanly to `[0, tpm_limit]`.
- **Redis Outage Policy:** Configurable `fail_open_on_redis_error` (default `true`, incrementing a fail-open warning counter so Redis blips don't take down production LLM traffic; set `false` for strict enforcement returning `503 Service Unavailable`).

---

### 3.4 Tenant-Isolated Two-Tier Response Cache (Redis L1 + pgvector HNSW L2)

OmniGate combines sub-millisecond exact caching with tenant-safe semantic similarity caching (`internal/cache/`):

#### Tier 1: Redis Exact Cache (`exact_redis.go`)
- **Key Structure:** `{prefix}:{tenant_id}:{model_alias}:{system_prompt_hash}:{messages_sha256}`
- **Canonicalization:** System/developer messages are extracted and SHA-256 hashed (`system_prompt_hash`), and all canonical `(role, content)` pairs are SHA-256 hashed (`messages_sha256`).
- **Latency:** `<1 ms` lookup in Redis 7; default TTL `15m`.

#### Tier 2: PostgreSQL `pgvector` HNSW Semantic Cache (`semantic_pgvector.go`)
- **Schema & HNSW Index (auto-migrated idempotently on startup):**
  ```sql
  CREATE EXTENSION IF NOT EXISTS vector;

  CREATE TABLE IF NOT EXISTS semantic_cache (
      id BIGSERIAL PRIMARY KEY,
      tenant_id TEXT NOT NULL,
      model_alias TEXT NOT NULL,
      system_prompt_hash TEXT NOT NULL,
      prompt_text TEXT NOT NULL,
      response_json JSONB NOT NULL,
      embedding VECTOR(384) NOT NULL,
      hit_count BIGINT NOT NULL DEFAULT 0,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      expires_at TIMESTAMPTZ NOT NULL
  );

  CREATE INDEX IF NOT EXISTS idx_semantic_cache_tenant_scope
      ON semantic_cache (tenant_id, model_alias, system_prompt_hash, expires_at);

  CREATE INDEX IF NOT EXISTS idx_semantic_cache_embedding_hnsw
      ON semantic_cache
      USING hnsw (embedding vector_cosine_ops)
      WITH (m = 16, ef_construction = 64);
  ```
- **Strict Tenant-Isolated Search Query:**
  ```sql
  SELECT id, response_json, 1 - (embedding <=> $4) AS similarity
  FROM semantic_cache
  WHERE tenant_id = $1
    AND model_alias = $2
    AND system_prompt_hash = $3
    AND expires_at > NOW()
  ORDER BY embedding <=> $4
  LIMIT 1
  ```
- **Similarity Threshold:** Default `>= 0.95`. L2 hits asynchronously promote the exact phrasing into L1 so repeat requests hit Redis in `<1 ms`.
- **Embedder Adapters (`embedder.go`):**
  - `HTTPEmbedder`: Calls OpenAI or Ollama `/v1/embeddings` using the shared tuned `*http.Client`.
  - `MockEmbedder`: Deterministic, pure-Go 384-dim L2-normalized content-word + character n-gram signed feature-hashing embedder for `$0`-cost CI and local semantic benchmarks.

#### Eligibility Guardrails & SSE Replay (`manager.go`)
- **Bypass Conditions:** Requests are never read from or written to cache when:
  - `temperature > max_temperature` (default `0.2`)
  - `X-Cache-Control` or `Cache-Control` includes `no-cache` or `no-store`
  - `X-Cache-Mode` is `off`, `none`, or `bypass` (`exact` restricts lookup to L1 only; `semantic` or omitted uses L1 → L2)
  - Upstream responses contain `tool_calls`, `function_call`, `content_filter`, or empty text
- **SSE Cache Replay:** When a `stream: true` request hits L1 or L2, OmniGate replays the cached completion as a spec-valid OpenAI SSE sequence (role delta → word-boundary content deltas → finish_reason delta → final usage chunk → `data: [DONE]\n\n`) via `http.Flusher`, attaching `X-OmniGate-Cache: HIT-L1|HIT-L2` and `X-OmniGate-Cache-Similarity`.
- **Async Write-Back:** Populates L1 & L2 via a bounded background worker pool (`write_workers: 4`, `write_queue_size: 256`) that drains cleanly on `SIGTERM`—never adding write latency to client responses.

---

### 3.5 Zero-Overhead Async FinOps Metering Pipeline

OmniGate decouples financial metering from request serving (`internal/finops/`):

#### Built-In Versioned Pricing Registry (`pricing.go`, Version `2025-01`)

| Provider | Model | Input (USD / 1M tokens) | Output (USD / 1M tokens) |
| :--- | :--- | :---: | :---: |
| OpenAI | `gpt-4o` | `$2.50` | `$10.00` |
| OpenAI | `gpt-4o-mini` | `$0.15` | `$0.60` |
| OpenAI | `gpt-4.1` | `$2.00` | `$8.00` |
| OpenAI | `gpt-4.1-mini` | `$0.40` | `$1.60` |
| OpenAI | `o3-mini` | `$1.10` | `$4.40` |
| Anthropic | `claude-3-5-sonnet-20241022` | `$3.00` | `$15.00` |
| Anthropic | `claude-3-7-sonnet-20250219` | `$3.00` | `$15.00` |
| Anthropic | `claude-3-5-haiku-20241022` | `$0.80` | `$4.00` |
| AWS Bedrock | `anthropic.claude-3-5-haiku-20241022-v1:0` | `$0.80` | `$4.00` |
| AWS Bedrock | `anthropic.claude-3-5-sonnet-20241022-v2:0` | `$3.00` | `$15.00` |
| AWS Bedrock | `amazon.nova-micro-v1:0` | `$0.035` | `$0.14` |
| Ollama | `llama3.2`, `llama3.1`, `qwen2.5` | `$0.00` | `$0.00` |

#### Asynchronous Batch Ledger (`ledger.go`)
- **Non-Blocking Ingestion:** Request handlers push `UsageEvent` structs onto a buffered Go channel (`capacity: 4096`). If full during extreme DB outage, events are dropped with an atomic counter rather than stalling live LLM traffic.
- **Bulk Persistence:** A single background worker flushes every **`500 ms`** OR **`200` events** via PostgreSQL's binary `COPY` protocol (`pgx.CopyFrom`) into `usage_ledger` (`timestamp`, `tenant_id`, `feature`, `model_alias`, `provider`, `actual_model`, `input_tokens`, `output_tokens`, `cost_usd`, `cache_saved_usd`, `cache_status`, `failover_count`, `ttft_ms`, `total_latency_ms`, `status_code`).
- **Graceful Shutdown:** On `SIGINT`/`SIGTERM`, after the HTTP server drains in-flight requests, `LedgerWorker.Close(ctx)` drains and flushes every remaining buffered event before exit.

---

### 3.6 Observability, Prometheus Telemetry & Grafana Dashboard

#### Prometheus Metric Catalog (`GET /metrics`, `internal/metrics/prometheus.go`)

| Metric Name | Type | Labels | Description |
| :--- | :--- | :--- | :--- |
| `omnigate_requests_total` | Counter | `tenant`, `feature`, `provider`, `model_alias`, `status`, `cache` | Total requests processed across all statuses and cache tiers. |
| `omnigate_proxy_overhead_seconds` | Histogram | *(none)* | Gateway processing latency **excluding** upstream wait (`0.1ms`–`250ms` buckets). |
| `omnigate_ttft_seconds` | Histogram | `provider`, `model` | Upstream Time-To-First-Token distribution (`5ms`–`10s` buckets). |
| `omnigate_tokens_total` | Counter | `tenant`, `feature`, `provider`, `direction` | Input and output token counters (`direction="input"\|"output"`). |
| `omnigate_cost_usd_total` | Counter | `tenant`, `feature`, `provider` | Cumulative billed upstream LLM spend in USD. |
| `omnigate_cache_savings_usd_total` | Counter | `tenant`, `tier` | Cumulative USD avoided via `HIT-L1` and `HIT-L2` cache hits. |
| `omnigate_failovers_total` | Counter | `from_provider`, `to_provider`, `reason` | Automatic failover transitions (`http_429`, `http_5xx`, `ttft_timeout`, `premature_eof`, `transport_error`). |
| `omnigate_circuit_breaker_state` | Gauge | `provider` | Live breaker state (`0=CLOSED`, `1=HALF_OPEN`, `2=OPEN`), synced on every scrape. |
| `omnigate_ratelimit_rejections_total` | Counter | `tenant`, `limit_type` | Total `429` rejections split by `rpm` vs `tpm`. |

#### Pre-Provisioned Grafana Dashboard (`deploy/grafana/dashboards/omnigate.json`)

Auto-provisioned on `http://localhost:3000` (`admin`/`admin`) with 10 live panels:
1. **Requests / sec** (by HTTP status & cache tier)
2. **Proxy Overhead p50 / p95 / p99** (gateway-only overhead)
3. **TTFT by Provider (p50 & p95)**
4. **Circuit Breaker States** (color-coded `CLOSED` / `HALF_OPEN` / `OPEN`)
5. **Automatic Failovers / min** (by `from_provider -> to_provider (reason)`)
6. **Cache Hit Rate (%)**
7. **Cache Savings ($ USD)** (L1 vs L2)
8. **Per-Tenant & Per-Feature Cost Burn Rate ($/hr)**
9. **Rate-Limit Rejections (429 / min)**
10. **Token Throughput** (input vs output tokens/sec)

---

## 4. Developer Integration & API Reference

### 4.1 SDK Quick Integration

**Python (Official `openai` SDK):**
```python
from openai import OpenAI

client = OpenAI(
    base_url="http://localhost:8080/v1",
    api_key="tenant-acme-key",
    default_headers={
        "X-Feature": "checkout-assistant",
        "X-Cache-Mode": "semantic",
    },
)

stream = client.chat.completions.create(
    model="smart-fast",
    stream=True,
    temperature=0.1,
    messages=[
        {"role": "system", "content": "You are a concise checkout assistant."},
        {"role": "user", "content": "How do I reset my account password?"},
    ],
)

for chunk in stream:
    if chunk.choices and chunk.choices[0].delta.content:
        print(chunk.choices[0].delta.content, end="", flush=True)
```

**TypeScript / Node.js (Official `openai` SDK):**
```ts
import OpenAI from "openai";

const client = new OpenAI({
  baseURL: "http://localhost:8080/v1",
  apiKey: "tenant-acme-key",
  defaultHeaders: {
    "X-Feature": "checkout-assistant",
    "X-Cache-Mode": "semantic",
  },
});

const resp = await client.chat.completions.create({
  model: "smart-fast",
  messages: [{ role: "user", content: "Summarize Go net/http keep-alive pools." }],
});
console.log(resp.choices[0].message.content);
```

### 4.2 HTTP Endpoints

| Method & Path | Auth Required | Purpose |
| :--- | :---: | :--- |
| `POST /v1/chat/completions` | Yes (`Bearer` or `X-API-Key`) | Canonical OpenAI chat completions (non-streaming JSON and streaming SSE). |
| `GET /healthz` | No | Liveness probe returning `{"status":"ok","service":"omnigate"}`. |
| `GET /metrics` | No | Prometheus exposition endpoint. |
| `GET /admin/circuit-breakers` *(alias: `/admin/circuits`)* | No | JSON array of per-provider `CircuitSnapshot`s (`state`, `error_rate`, `slow_rate`, `p95_ttft`, `transitions`). |
| `GET /admin/finops/summary?window=24h` | No | JSON `FinOpsSummary` with spend by tenant, feature, and provider, cache savings $, cache hit rate, and failover rate. |
| `POST /admin/chaos` *(mock-upstream)* | No | Updates runtime fault injection (`error_429_rate`, `error_503_rate`, `ttft_ms`, `token_delay_ms`, `tokens_per_response`). |
| `GET /admin/stats` *(mock-upstream)* | No | Live request, active stream, canceled stream, and error injection counters. |

### 4.3 HTTP Header Contract

#### Request Headers

| Header | Example | Behavior |
| :--- | :--- | :--- |
| `Authorization` | `Bearer tenant-acme-key` | Primary tenant authentication header. |
| `X-API-Key` | `tenant-acme-key` | Alternative tenant authentication header. |
| `X-Feature` | `checkout-assistant` | FinOps & Prometheus feature attribution tag (defaults to `"default"`). |
| `X-Cache-Mode` | `semantic` \| `exact` \| `off` | Controls L1/L2 lookup (`semantic` = L1+L2, `exact` = L1 only, `off` = bypass). |
| `X-Cache-Control` / `Cache-Control` | `no-cache` \| `no-store` | Forces cache bypass for both reads and writes. |

#### Response Headers

| Header | Example | Meaning |
| :--- | :--- | :--- |
| `X-OmniGate-Provider` | `openai-primary` \| `anthropic-fallback` \| `cache` | Upstream provider that served the request (or `cache` on hit). |
| `X-OmniGate-Model` | `claude-3-5-haiku-20241022` | Concrete upstream model name resolved from the virtual alias. |
| `X-OmniGate-Tenant` | `tenant-acme` | Authenticated tenant ID. |
| `X-OmniGate-Failover-Count` | `0`, `1`, `2` | Number of failed upstream attempts transparently retried before succeeding. |
| `X-OmniGate-TTFT-Ms` | `14` | Measured Time-To-First-Token in milliseconds (`0` on cache hit). |
| `X-OmniGate-Proxy-Overhead-Ms` | `1.420` | Gateway-only overhead in milliseconds excluding upstream wait. |
| `X-OmniGate-Cache` | `HIT-L1` \| `HIT-L2` \| `MISS` \| `BYPASS` | Cache resolution outcome. |
| `X-OmniGate-Cache-Similarity` | `0.9742` | Cosine similarity score (present on `HIT-L2` hits). |
| `X-RateLimit-Limit-Requests` | `600` | Tenant RPM quota. |
| `X-RateLimit-Remaining-Requests` | `599` | Remaining RPM tokens in bucket. |
| `X-RateLimit-Limit-Tokens` | `200000` | Tenant TPM quota. |
| `X-RateLimit-Remaining-Tokens` | `199740` | Remaining TPM tokens in bucket. |
| `Retry-After` | `1` | Minimum seconds to wait before retrying (set on `429` rejections). |

### 4.4 Error Schema & Status Codes

All error responses conform to OpenAI's canonical JSON error envelope:
```json
{
  "error": {
    "message": "rate limit exceeded (rpm quota)",
    "type": "rate_limit_error",
    "param": null,
    "code": "rate_limit_exceeded"
  }
}
```

| HTTP Status | Condition |
| :---: | :--- |
| `400` | Malformed JSON body, missing `model`, empty `messages`, or invalid `?window=` duration. |
| `401` | Missing or unrecognized tenant API key. |
| `404` | Requested virtual model alias not found in `models`. |
| `429` | Tenant RPM/TPM quota exceeded (includes `Retry-After` + `X-RateLimit-*`) or upstream rate limit exhausted across all fallbacks. |
| `502` | Unclassified upstream transport failure after exhausting failover chain. |
| `503` | All providers unavailable or Redis down with `fail_open_on_redis_error: false`. |
| `504` | All providers exceeded `ttft_timeout` before emitting token #1. |

---

## 5. Configuration Reference (`configs/gateway.yaml`)

OmniGate validates configuration strictly on boot (`yaml.Decoder.KnownFields(true)` rejects typos/unknown keys) and supports `${VAR}` and `${VAR:-default}` environment variable interpolation.

| Section | Key | Default | Validation / Notes |
| :--- | :--- | :--- | :--- |
| **`server`** | `addr` | `:8080` | Overrideable via `-addr` CLI flag. |
| | `read_header_timeout` / `read_timeout` | `10s` / `60s` | Protects against slowloris headers/bodies. |
| | `write_timeout` | `0s` | Must remain `0s` so long-lived SSE streams are governed by `r.Context()`. |
| | `idle_timeout` / `shutdown_timeout` | `120s` / `15s` | Graceful drain window on `SIGTERM`. |
| **`transport`** | `max_idle_conns` | `512` | **Hard invariant: must be `>= 512`.** |
| | `max_idle_conns_per_host` | `128` | **Hard invariant: must be `>= 128`.** |
| | `idle_conn_timeout` | `90s` | Must be `> 0`. |
| | `response_header_timeout` | `30s` | Explicit upstream header deadline; must be `> 0`. |
| | `dial_timeout` / `tls_handshake_timeout` | `5s` / `10s` | TCP dial & TLS handshake caps. |
| **`circuit_breaker`** | `window` / `bucket_duration` | `30s` / `1s` | Sliding window size & ring-buffer granularity. |
| | `min_samples` | `5` | Minimum active-window samples required before tripping. |
| | `max_error_rate` | `0.30` | Trip `CLOSED -> OPEN` if error ratio exceeds this value. |
| | `ttft_slo` / `max_slow_rate` | `1500ms` / `0.50` | Trip `CLOSED -> OPEN` if TTFT breach ratio exceeds `max_slow_rate`. |
| | `open_cooldown` / `probe_requests` | `15s` / `3` | Cooldown before `HALF_OPEN` and consecutive successes required to close. |
| **`redis`** | `addr`, `password`, `db`, `pool_size` | `""`, `""`, `0`, `64` | Required when `rate_limit.enabled: true`. |
| | `dial_timeout` / `read_timeout` / `write_timeout` | `2s` / `1s` / `1s` | Tight Redis timeouts protect gateway tail latency. |
| **`rate_limit`** | `enabled` | `false` (`true` in default yaml) | Enables atomic Redis Lua RPM + TPM middleware. |
| | `fail_open_on_redis_error` | `true` | Allows traffic with warning counter if Redis is unreachable. |
| | `default_max_tokens_reserve` | `256` | Output token reserve when request omits `max_tokens`. |
| | `key_prefix` / `key_ttl` | `rl` / `2m` | Redis key namespace and idle bucket expiry. |
| **`postgres`** | `dsn`, `max_conns`, `min_conns` | `""`, `16`, `2` | Shared `pgxpool` for L2 `pgvector` cache and `usage_ledger`. |
| **`cache`** | `enabled`, `l1_enabled`, `l2_enabled` | `false`, `true`, `true` | Enables two-tier caching (`enabled: true` in default yaml). |
| | `l1_ttl` / `l2_ttl` | `15m` / `1h` | Entry expiration windows. |
| | `similarity_threshold` | `0.95` | Minimum cosine similarity for `HIT-L2`. |
| | `max_temperature` | `0.2` | Requests with `temperature > max_temperature` bypass cache. |
| | `write_workers` / `write_queue_size` | `4` / `256` | Bounded async write-back pool. |
| | `embedder.type` / `dimensions` / `timeout` | `mock` / `384` / `5s` | Supports `mock`, `openai`, or `ollama`. |
| **`providers`** | `type`, `base_url`, `api_key`, `timeout` | `60s` | `type` ∈ `{openai, ollama, anthropic, bedrock}`; Bedrock also accepts `aws_region`, `aws_access_key_id`, `aws_secret_access_key`. |
| **`models`** | `targets[].{provider, model, priority, ttft_timeout}` | `ttft_timeout: 5s` | Automatically sorted ascending by `priority`. |
| **`tenants`** | `id`, `name`, `api_key`, `tier`, `rpm_limit`, `tpm_limit` | — | Unique `id` and `api_key` enforced; `tier` ∈ `{free, pro, enterprise}`. |

---

## 6. Security, Multi-Tenancy & Systems Invariants

OmniGate enforces six non-negotiable engineering invariants across the codebase (codified in `AGENTS.md` and validated by automated tests):

1. **Tuned Shared HTTP Transport Always:** Zero usage of `http.DefaultClient` or `http.DefaultTransport`. All upstream provider adapters and HTTP embedders share one `*http.Transport` with `MaxIdleConns >= 512`, `MaxIdleConnsPerHost >= 128`, `IdleConnTimeout: 90s`, and explicit `ResponseHeaderTimeout`.
2. **Zero-Leak Streaming & Context Cancellation:** Every response body is closed (`defer resp.Body.Close()`), error bodies are bounded-drained (`1 MiB` cap) for TCP connection reuse, every SSE chunk flushes immediately via `http.Flusher`, and `r.Context()` cancellation aborts upstream connections immediately (verified with goroutine-count leak assertions).
3. **Zero Hot-Path DB Blocking:** PostgreSQL writes never execute synchronously on request handling paths; `UsageEvent` records flow through a `4096`-buffered channel to an async `pgx.CopyFrom` batch worker with graceful `SIGTERM` flush.
4. **Atomic Rate Limiting Only:** Single-script Redis Lua check-and-deduct prevents concurrent burst race leaks and guarantees standard `X-RateLimit-*` + `Retry-After` headers.
5. **Strict Multi-Tenant Cache Isolation:** Both L1 Redis keys and L2 `pgvector` SQL queries **mandatorily** require and filter by `tenant_id` AND `system_prompt_hash`—rejecting empty scopes defensively so cross-tenant or cross-system-prompt leakage is impossible by construction.
6. **Hardened Packaging & Zero-Cost Local Verification:**
   - Inbound request bodies capped at `10 MiB` (`io.LimitReader`) to prevent memory exhaustion.
   - Multi-stage distroless container runs as `nonroot:nonroot` with no shell or package manager.
   - Secrets (`OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `POSTGRES_PASSWORD`, tenant API keys) are injected strictly via environment variable interpolation.
   - Pure Go (`CGO_ENABLED=0`) builds cleanly on Windows, Linux, and macOS, with all unit, integration, and load tests executable locally at `$0` external API spend.

---

## 7. Performance Benchmarks & Chaos Verification

### 7.1 Recorded Local Benchmarks

Measured on **Intel Core Ultra 9 185H** (Windows 11, Go `1.27.4`, `CGO_ENABLED=0` for benchmarks, zero external API calls):

| Workload | Throughput / Availability | Latency | Memory / Allocations |
| :--- | :--- | :--- | :--- |
| **End-to-End Full-Stack Steady Load** (`BenchmarkGatewayEndToEndSteadyLoad`: HTTP + Redis Lua RL + L1/L2 Cache + 384-dim Embedder + Router + SSE + Prometheus + Async FinOps) | **2,564 req/s** | Proxy Overhead: **p50 = 4.96 ms**, **p95 = 10.75 ms**, **p99 = 14.75 ms** | `586 KB/op` (end-to-end HTTP+Redis+SSE) |
| **Anthropic → OpenAI SSE Translation** (`BenchmarkAnthropicSSETranslation`, 53 chunks/stream incl. JSON marshal) | **188,759 chunks/sec** | **280.8 µs/stream** (~5.3 µs/chunk) | `231 KB/stream`, `3,290 allocs/stream` |
| **OpenAI SSE Stream Decode** (`BenchmarkOpenAISSEStreamDecode`, 53 chunks/stream) | **210,916 chunks/sec** | **251.3 µs/stream** (~4.7 µs/chunk) | `120 KB/stream`, `1,587 allocs/stream` |
| **OpenAI → Anthropic Request Translation** (`BenchmarkAnthropicRequestTranslation`) | **~947,000 req/s** | **1,055 ns/op** | `497 B/op`, `5 allocs/op` |
| **Sliding-Window Circuit Breaker** (`BenchmarkCircuitBreakerAllowRecord`, parallel) | **~9.19M ops/sec** | **108.8 ns/op** | **`0 B/op`, `0 allocs/op`** |
| **Router Non-Streaming Dispatch** (`BenchmarkRouterNonStreamingDispatch`) | **~1.88M req/s** | **532.4 ns/op** | `744 B/op`, `10 allocs/op` |
| **Router Pre-First-Byte Streaming** (`BenchmarkRouterStreamingPreFirstByte`, 22 chunks) | **32.1M chunks/sec** | **685.2 ns/op** | `896 B/op`, `14 allocs/op` |
| **Chaos Failover E2E** (Primary 100% `503` & `2500ms` TTFT stall → Backup Anthropic) | **100.0% availability** | Post-trip direct Backup routing: **`<50 ms`** | Zero leaked streams or goroutines |

### 7.2 Automated Test & Load Verification Matrix

| Test Layer | Tooling | What It Proves |
| :--- | :--- | :--- |
| **Unit & Concurrency Suite** | `go test -race -count=1 ./...` (pure Go + `miniredis/v2` + injectable clocks) | Deterministic CB transitions (0 sleeps), 50-goroutine `RPM=10` exact 10/40 split, TPM rejection preserving RPM, post-stream refund clamping, L1/L2 tenant & system-prompt isolation, 1,000 concurrent FinOps events with 0 drops. |
| **End-to-End Integration Suite** | `internal/gateway/*_e2e_test.go` against in-process `mockupstream` | Non-streaming & SSE across OpenAI + Anthropic, mid-stream cancel with zero goroutine leaks, dual-mock `503` & TTFT failover, SSE cache replay, `/metrics` 9-family verification, `/admin/finops/summary`. |
| **k6 Load & Chaos Suite** | `loadtest/steady_load.js`, `chaos_failover.js`, `ratelimit_burst.js` | 20→100→200 VU steady load (`p95 < 15ms`, `<0.1%` error), 3-stage live chaos trip & `HALF_OPEN` recovery (`>99%` availability), 50-VU concurrent rate-limit burst (`0` 5xx). |
| **Multi-OS CI Pipeline** | `.github/workflows/ci.yml` (`ubuntu-latest` + `windows-latest`) | Zero-CGO builds, `go vet`, `go test -race`, micro-benchmarks, `docker compose config`, and `<20 MB` distroless image builds on every push/PR. |

---

## 8. Deployment, Scaling & Operations Runbooks

### 8.1 Container & Docker Compose Deployment

- **Single-Command Local / Staging Stack:** `docker compose up --build` starts Redis 7, PostgreSQL 16 (`pgvector`), Primary & Backup Chaos Mock Upstreams, OmniGate (`:8080`), Prometheus (`:9090`), and Grafana (`:3000`).
- **Multi-Stage Distroless Image:** `Dockerfile` compiles statically linked Linux binaries (`CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w"`) into `gcr.io/distroless/static-debian12:nonroot` (includes Mozilla CA certificates for TLS calls to OpenAI/Anthropic/Bedrock).

### 8.2 Production Horizontal Scaling Topology

OmniGate gateway pods are **stateless** with respect to rate limits, caches, and FinOps ledgers:
- **Gateway Tier:** Deploy `N` replicas behind an L7 load balancer (ALB / Envoy / NGINX) with SSE response buffering disabled (`X-Accel-Buffering: no` is already emitted by OmniGate) and liveness/readiness probes pointed at `GET /healthz`.
- **Redis Tier:** Shared Redis 7 primary/cluster for atomic Lua RPM/TPM buckets and L1 exact cache. Because keys use `{tenant_id}` hash tags, Redis Cluster scales horizontally without `CROSSSLOT` errors.
- **PostgreSQL + `pgvector` Tier:** Shared PostgreSQL 16 instance (or read-replica topology for L2 semantic reads) running HNSW (`m = 16, ef_construction = 64`) and partitioned `usage_ledger` retention.
- **Circuit Breaker Locality:** Circuit breakers run in-memory per gateway replica (`108.8 ns/op`, zero external dependency), ensuring failover decisions remain instantaneous even during Redis/Postgres degradation.

### 8.3 Operational Runbooks

| Scenario | Gateway Behavior | Operator Action |
| :--- | :--- | :--- |
| **Primary LLM Provider Outage (`503`/`429`/TTFT Stall)** | Primary breaker trips `OPEN`; traffic routes directly to Fallback #1 in `<50 ms`; `omnigate_circuit_breaker_state{provider=...}` = `2`; `omnigate_failovers_total` increments. | Monitor `GET /admin/circuit-breakers`. No manual intervention required—OmniGate automatically probes `HALF_OPEN` after `open_cooldown` (15s) and restores primary traffic once `probe_requests` (3) fast probes succeed. |
| **Redis Outage** | With `fail_open_on_redis_error: true` (default), rate limiting fails open with warning logs/counters and L1 cache degrades gracefully to `MISS`. | Restore Redis connectivity; gateway auto-reconnects via `go-redis/v9` pool without restart. Set `fail_open_on_redis_error: false` if strict quota enforcement overrides availability. |
| **PostgreSQL Outage** | L2 semantic cache degrades cleanly to `MISS` (L1 exact cache continues serving). FinOps `LedgerWorker` buffers up to `4096` events and logs batch write warnings without blocking client completions. | Restore PostgreSQL; buffered events flush on the next 500ms tick. |
| **Zero-Downtime Rolling Deploy** | On `SIGTERM`, `http.Server.Shutdown` drains active SSE streams up to `shutdown_timeout` (15s), then `Gateway.Close()` flushes all queued L1/L2 cache writes and FinOps `UsageEvent` batches cleanly. | Configure Kubernetes `terminationGracePeriodSeconds: 30` (greater than `shutdown_timeout` + 5s ledger flush). |

---

## 9. Codebase Architecture & Module Map

```text
OmniGate/
├── AGENTS.md                                  # Non-negotiable systems & networking invariants
├── Dockerfile                                 # Multi-stage distroless build (omnigate + mock-upstream)
├── docker-compose.yml                         # 7-service turnkey deployment stack
├── .github/workflows/ci.yml                   # Multi-OS CI (Ubuntu + Windows) + Docker verification
├── configs/
│   └── gateway.yaml                           # Reference YAML configuration with env interpolation
├── cmd/
│   ├── omnigate/main.go                       # Gateway entrypoint & dependency wiring
│   └── mock-upstream/main.go                  # Standalone chaos-injectable mock LLM server
├── docs/
│   └── OMNIGATE_PRODUCT_DOCUMENTATION.md      # This product & technical reference manual
├── internal/
│   ├── config/                                # Strict YAML loader, env expansion & invariant validation
│   ├── openai/                                # Canonical OpenAI types preserving unknown JSON fields
│   ├── provider/                              # Tuned http.Transport + OpenAI/Ollama, Anthropic SSE & Bedrock adapters
│   ├── router/                                # Sliding-window TTFT circuit breaker & pre-first-byte failover router
│   ├── ratelimit/                             # Atomic Redis Lua scripts (RPM+TPM, reconciliation) & middleware
│   ├── cache/                                 # Embedder (HTTP + Mock), Redis L1, pgvector L2, SSE replay & async pool
│   ├── finops/                                # Versioned pricing registry & async pgx.CopyFrom usage_ledger worker
│   ├── metrics/                               # Isolated Prometheus registry & 9 metric families
│   ├── gateway/                               # Core HTTP reverse-proxy handler, admin APIs, E2E & load tests
│   └── mockupstream/                          # Reusable OpenAI + Anthropic chaos mock server library
├── deploy/
│   ├── prometheus.yml                         # Prometheus 5s scrape configuration
│   └── grafana/
│       ├── provisioning/                      # Auto-provisioned Prometheus datasource & dashboard loader
│       └── dashboards/omnigate.json           # 10-panel FinOps & latency observability dashboard
└── loadtest/
    ├── README.md                              # Reproducible k6 & Go benchmark runbook
    ├── steady_load.js                         # 20->100->200 VU throughput & proxy overhead benchmark
    ├── chaos_failover.js                      # 3-stage automated chaos failover & recovery test
    └── ratelimit_burst.js                     # 50-VU single-tenant atomic rate-limit burst test
```
