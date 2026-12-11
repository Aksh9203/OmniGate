-- Post-Completion TPM Bucket Reconciliation
-- KEYS[1]: rl:{tenant}:tpm
-- ARGV[1]: now_ms
-- ARGV[2]: tpm_limit (capacity)
-- ARGV[3]: estimated_tokens
-- ARGV[4]: actual_tokens
-- ARGV[5]: ttl_ms
-- Returns: {remaining_tpm}

local tpm_key = KEYS[1]

local now_ms = tonumber(ARGV[1])
local tpm_limit = tonumber(ARGV[2])
local est_tokens = tonumber(ARGV[3])
local actual_tokens = tonumber(ARGV[4])
local ttl_ms = tonumber(ARGV[5])

if tpm_limit <= 0 then
    return {0}
end

local data = redis.call("HMGET", tpm_key, "tokens", "last_refill_ms")
local cur_tokens = tonumber(data[1])
local last_ms = tonumber(data[2])

if cur_tokens == nil or last_ms == nil then
    cur_tokens = tpm_limit
else
    local elapsed = now_ms - last_ms
    if elapsed < 0 then
        elapsed = 0
    end
    local rate_per_ms = tpm_limit / 60000.0
    cur_tokens = cur_tokens + (elapsed * rate_per_ms)
    if cur_tokens > tpm_limit then
        cur_tokens = tpm_limit
    end
end

-- delta = actual - estimated:
--   delta < 0 => actual < estimated => refund unused reserved tokens
--   delta > 0 => actual > estimated => debit overage tokens
local delta = actual_tokens - est_tokens
local updated = cur_tokens - delta
if updated < 0 then
    updated = 0
elseif updated > tpm_limit then
    updated = tpm_limit
end

redis.call("HSET", tpm_key, "tokens", tostring(updated), "last_refill_ms", tostring(now_ms))
redis.call("PEXPIRE", tpm_key, ttl_ms)

return {math.floor(updated)}
