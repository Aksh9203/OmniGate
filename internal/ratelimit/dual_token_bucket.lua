-- Atomic Dual-Bucket (RPM + TPM) Token Bucket Rate Limiter
-- KEYS[1]: rl:{tenant}:rpm
-- KEYS[2]: rl:{tenant}:tpm
-- ARGV[1]: now_ms
-- ARGV[2]: rpm_limit (<= 0 means unlimited)
-- ARGV[3]: tpm_limit (<= 0 means unlimited)
-- ARGV[4]: estimated_tokens
-- ARGV[5]: ttl_ms
-- Returns: {allowed (0|1), remaining_rpm, remaining_tpm, retry_after_ms, limit_type ("rpm"|"tpm"|"")}

local rpm_key = KEYS[1]
local tpm_key = KEYS[2]

local now_ms = tonumber(ARGV[1])
local rpm_limit = tonumber(ARGV[2])
local tpm_limit = tonumber(ARGV[3])
local est_tokens = tonumber(ARGV[4])
local ttl_ms = tonumber(ARGV[5])

local function read_and_refill(key, capacity)
    if capacity <= 0 then
        return 0
    end
    local data = redis.call("HMGET", key, "tokens", "last_refill_ms")
    local cur_tokens = tonumber(data[1])
    local last_ms = tonumber(data[2])
    if cur_tokens == nil or last_ms == nil then
        return capacity
    end
    local elapsed = now_ms - last_ms
    if elapsed < 0 then
        elapsed = 0
    end
    local rate_per_ms = capacity / 60000.0
    local refilled = cur_tokens + (elapsed * rate_per_ms)
    if refilled > capacity then
        refilled = capacity
    end
    return refilled
end

local rpm_tokens = read_and_refill(rpm_key, rpm_limit)
local tpm_tokens = read_and_refill(tpm_key, tpm_limit)

local rpm_ok = (rpm_limit <= 0) or (rpm_tokens >= 1.0)
local tpm_ok = (tpm_limit <= 0) or (tpm_tokens >= est_tokens)

-- All-or-nothing check: neither bucket is deducted if either check fails.
if (not rpm_ok) or (not tpm_ok) then
    local retry_after_ms = 0
    local limit_type = ""
    if not rpm_ok then
        local deficit = 1.0 - rpm_tokens
        retry_after_ms = math.ceil(deficit / (rpm_limit / 60000.0))
        limit_type = "rpm"
    end
    if not tpm_ok then
        local deficit = est_tokens - tpm_tokens
        local tpm_retry = math.ceil(deficit / (tpm_limit / 60000.0))
        if not rpm_ok then
            if tpm_retry > retry_after_ms then
                retry_after_ms = tpm_retry
                limit_type = "tpm"
            end
        else
            retry_after_ms = tpm_retry
            limit_type = "tpm"
        end
    end
    if retry_after_ms < 1 then
        retry_after_ms = 1
    end
    local rem_rpm = math.floor(rpm_tokens)
    if rem_rpm < 0 then rem_rpm = 0 end
    local rem_tpm = math.floor(tpm_tokens)
    if rem_tpm < 0 then rem_tpm = 0 end
    return {0, rem_rpm, rem_tpm, retry_after_ms, limit_type}
end

if rpm_limit > 0 then
    rpm_tokens = rpm_tokens - 1.0
    if rpm_tokens < 0 then rpm_tokens = 0 end
    redis.call("HSET", rpm_key, "tokens", tostring(rpm_tokens), "last_refill_ms", tostring(now_ms))
    redis.call("PEXPIRE", rpm_key, ttl_ms)
end

if tpm_limit > 0 then
    tpm_tokens = tpm_tokens - est_tokens
    if tpm_tokens < 0 then tpm_tokens = 0 end
    redis.call("HSET", tpm_key, "tokens", tostring(tpm_tokens), "last_refill_ms", tostring(now_ms))
    redis.call("PEXPIRE", tpm_key, ttl_ms)
end

return {1, math.floor(rpm_tokens), math.floor(tpm_tokens), 0, ""}
