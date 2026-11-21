-- Token bucket, executed atomically inside Redis (no read-modify-write races
-- between API replicas).
--
-- KEYS[1]  bucket key, e.g. ratelimit:{tenant_id}
-- ARGV[1]  refill rate (tokens per second)
-- ARGV[2]  capacity (burst size)
-- ARGV[3]  now in milliseconds (supplied by the caller; scripts that read the
--          clock are not deterministic under some managed Redis offerings)
-- ARGV[4]  cost (number of tokens this request needs)
--
-- Returns {allowed (0|1), remaining tokens (string), retry_after_ms}
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])

local state = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if tokens == nil then
  tokens = capacity
  ts = now
end

local elapsed = math.max(0, now - ts) / 1000.0
tokens = math.min(capacity, tokens + elapsed * rate)

local allowed = 0
local retry_after = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_after = math.ceil((cost - tokens) / rate * 1000)
end

redis.call('HSET', key, 'tokens', tokens, 'ts', now)
-- Expire idle buckets once they would be full again anyway.
redis.call('PEXPIRE', key, math.ceil(capacity / rate * 1000) + 1000)
return {allowed, tostring(tokens), retry_after}
