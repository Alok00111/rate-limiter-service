-- Token bucket. A direct translation of tokenBucket() in limiter.go.
--
-- KEYS[1]  bucket key (hash with fields "tokens" and "ts")
-- ARGV[1]  refill rate, tokens per microsecond
-- ARGV[2]  burst (bucket capacity)
-- ARGV[3]  cost of this request
-- ARGV[4]  current time in microseconds, or "" to use the Redis server clock.
--          Using the Redis clock means every service instance agrees on
--          time even if their own clocks drift.
--
-- Returns {allowed (0/1), remaining, retry_after_us, reset_after_us}

local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local now
if ARGV[4] ~= "" then
  now = tonumber(ARGV[4])
else
  local t = redis.call("TIME")
  now = tonumber(t[1]) * 1000000 + tonumber(t[2])
end

local state = redis.call("HMGET", KEYS[1], "tokens", "ts")
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if tokens == nil or ts == nil then
  tokens = burst
  ts = now
end

local elapsed = now - ts
if elapsed < 0 then elapsed = 0 end
tokens = math.min(burst, tokens + elapsed * rate)

local allowed = 0
local retry = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry = math.ceil((cost - tokens) / rate)
end

local reset = math.ceil((burst - tokens) / rate)
-- %.17g round-trips a double exactly, so no precision is lost between calls.
redis.call("HSET", KEYS[1], "tokens", string.format("%.17g", tokens), "ts", string.format("%d", now))
-- Once the bucket would be full again the key carries no information: expire it.
redis.call("PEXPIRE", KEYS[1], math.ceil(burst / rate / 1000) + 1000)

return {allowed, math.floor(tokens), retry, reset}
