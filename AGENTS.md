# AGENTS.md — OmniGate Engineering Rules

## Systems & Networking Invariants (NEVER VIOLATE)
1. **Tuned HTTP Transport Always:** NEVER use `http.DefaultClient` or `http.DefaultTransport` for upstream calls. Use a shared configured `*http.Transport` with `MaxIdleConns >= 512`, `MaxIdleConnsPerHost >= 128`, `IdleConnTimeout: 90s`, and explicit `ResponseHeaderTimeout`.
2. **Zero-Leak Streaming & Context Cancellation:** Always `defer resp.Body.Close()`, drain/close bodies on error paths, flush every SSE chunk via `http.Flusher`, and abort upstream requests immediately when `r.Context().Done()` fires.
3. **Zero Hot-Path Blocking for Metering:** Never synchronously `INSERT` usage logs into PostgreSQL on the request hot path. Push `UsageEvent` structs onto a buffered channel drained by an asynchronous batch-writer goroutine (with graceful flush on `SIGTERM`).
4. **Atomic Rate Limiting Only:** Rate limit check-and-deduct MUST happen inside a single Redis Lua script (no separate `GET` then `SET`). Return standard `X-RateLimit-Limit-Requests`, `X-RateLimit-Remaining-Requests`, `X-RateLimit-Remaining-Tokens`, and `Retry-After` headers.
5. **Multi-Tenant Cache Isolation:** Every L1 and L2 cache key/query MUST filter by `tenant_id` AND `system_prompt_hash` so one tenant can NEVER receive another tenant's cached completion.
6. **Zero-Cost Local Testing:** Every unit test, integration test, and k6 load test MUST work against `cmd/mock-upstream` with `$0` external LLM API spend. Keep core Go packages pure Go (zero CGO).

## Verification Standard
- Every phase must pass `go vet ./...` and `go test -race ./...` with zero race conditions before claiming completion.
