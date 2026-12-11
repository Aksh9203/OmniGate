# OmniGate Load Testing & Chaos Failover Suite (`$0` API Spend)

All benchmarks run locally against `cmd/mock-upstream` + `docker-compose.yml` with zero external LLM API calls.

## 1. Start Local Infrastructure
```bash
docker compose up -d
```
This starts Redis 7 (`:6379`), PostgreSQL 16 + `pgvector` (`:5432`), Prometheus (`:9090`), and Grafana (`:3000`, `admin`/`admin` with pre-provisioned **OmniGate — LLM Gateway & FinOps Observability** dashboard).

## 2. Start Chaos Mock Upstreams
For `steady_load.js` and `ratelimit_burst.js`, one mock upstream on `:9000` is sufficient.
For `chaos_failover.js`, run **two separate mock upstreams** (Primary OpenAI on `:9000`, Backup Anthropic on `:9001`):

```bash
# Terminal 1 — Primary mock (OpenAI)
go run ./cmd/mock-upstream -addr :9000 -ttft_ms 10 -token_delay_ms 2 -tokens_per_response 8

# Terminal 2 — Backup mock (Anthropic)
go run ./cmd/mock-upstream -addr :9001 -ttft_ms 10 -token_delay_ms 2 -tokens_per_response 8
```

## 3. Start OmniGate
```bash
# Terminal 3 (Linux/macOS)
OPENAI_BASE_URL=http://127.0.0.1:9000 \
ANTHROPIC_BASE_URL=http://127.0.0.1:9001 \
go run ./cmd/omnigate -config configs/gateway.yaml

# Terminal 3 (Windows PowerShell)
$env:OPENAI_BASE_URL="http://127.0.0.1:9000"
$env:ANTHROPIC_BASE_URL="http://127.0.0.1:9001"
go run ./cmd/omnigate -config configs/gateway.yaml
```

## 4. Run k6 Load & Chaos Benchmarks

### A. Steady Load & Proxy Overhead (`20 -> 100 -> 200 VUs`)
Mixes JSON + SSE streaming + 30% repeated/paraphrased prompts. Asserts `p(95)` proxy overhead `< 15ms` and error rate `< 0.1%`:
```bash
k6 run loadtest/steady_load.js
```

### B. 3-Stage Chaos Failover & Circuit Breaker Recovery (`0–70s`)
Injects 80% `503` + `2500ms` TTFT on Primary at `t=20s` via `POST :9000/admin/chaos`, verifies Primary trips `OPEN` while client SSE traffic stays `> 99%` successful via Backup Anthropic, then clears chaos at `t=45s` and verifies `HALF_OPEN -> CLOSED` recovery:
```bash
k6 run loadtest/chaos_failover.js
```

### C. Concurrent Rate-Limit Burst Accuracy (`50 VUs`)
Hammers `tenant-free-key` (`rpm_limit: 60`) from 50 simultaneous VUs to verify atomic Redis Lua `429` + `Retry-After` + `X-RateLimit-*` compliance with zero `5xx` errors:
```bash
k6 run loadtest/ratelimit_burst.js
```

## 5. Run 5-Second Go Micro-Benchmarks (No `k6` Required)
Measures raw SSE translation throughput (`chunks/sec`), router pre-first-byte buffering, and concurrent circuit breaker throughput:
```bash
go test -bench=. -benchmem ./internal/...
```
