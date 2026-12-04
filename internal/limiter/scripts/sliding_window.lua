-- Sliding window counter. A direct translation of slidingWindow() in limiter.go.
--
-- KEYS[1]  window key (hash with fields "start", "cur", "prev")
-- ARGV[1]  limit per window
-- ARGV[2]  window length in microseconds
-- ARGV[3]  cost of this request
-- ARGV[4]  current time in microseconds, or "" to use the Redis server clock
--
-- Returns {allowed (0/1), remaining, retry_after_us, reset_after_us}

local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local now
if ARGV[4] ~= "" then
  now = tonumber(ARGV[4])
else
  local t = redis.call("TIME")
  now = tonumber(t[1]) * 1000000 + tonumber(t[2])
end

local cur_start = now - (now % window)
local state = redis.call("HMGET", KEYS[1], "start", "cur", "prev")
local start = tonumber(state[1]) or 0
local cur = tonumber(state[2]) or 0
local prev = tonumber(state[3]) or 0

if start ~= cur_start then
  if start == cur_start - window then
    prev = cur
  else
    prev = 0
  end
  cur = 0
  start = cur_start
end

local elapsed = now - cur_start
local weight = (window - elapsed) / window
local estimate = prev * weight + cur

local allowed = 0
local retry = 0
if estimate + cost <= limit then
  cur = cur + cost
  estimate = estimate + cost
  allowed = 1
elseif cur + cost > limit then
  retry = window - elapsed
else
  local need_weight = (limit - cost - cur) / prev
  local need_elapsed = math.ceil(window * (1 - need_weight))
  retry = need_elapsed - elapsed
end

local remaining = math.max(0, math.floor(limit - estimate))
local reset = 0
if cur > 0 then
  reset = 2 * window - elapsed
elseif prev > 0 then
  reset = window - elapsed
end

redis.call("HSET", KEYS[1], "start", string.format("%d", start), "cur", cur, "prev", prev)
redis.call("PEXPIRE", KEYS[1], math.ceil(2 * window / 1000) + 1000)

return {allowed, remaining, retry, reset}
