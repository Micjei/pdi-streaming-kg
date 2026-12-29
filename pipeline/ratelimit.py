"""Distributed token-bucket rate limiter in Redis.

All extractor instances share one bucket, so the limit holds for the whole pipeline, not per worker.
The bucket refills at `rpm / 60` tokens per second up to `burst`; each LLM request takes one token.
The check-and-take step runs as a Lua script, which Redis executes atomically, so concurrent
workers can never take the same token. Redis' own clock is used, so worker clocks do not matter.
"""
import time

import redis

_TOKEN_BUCKET = """
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1]) or burst
local ts = tonumber(state[2]) or now
tokens = math.min(burst, tokens + (now - ts) / 1000 * rate)
local wait = 0
if tokens >= 1 then
  tokens = tokens - 1
else
  wait = math.ceil((1 - tokens) / rate * 1000)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', now)
redis.call('PEXPIRE', KEYS[1], 600000)
return wait
"""


class RateLimiter:
    def __init__(self, client: redis.Redis, rpm: float, burst: int = 1, key: str = "ratelimit:llm"):
        self.rpm, self.burst, self.key = rpm, max(burst, 1), key
        self._script = client.register_script(_TOKEN_BUCKET)

    def acquire(self) -> float:
        """Block until a token is available. Returns the time waited in ms (0 if unlimited)."""
        if self.rpm <= 0:
            return 0.0
        waited = 0.0
        while True:
            wait_ms = int(self._script(keys=[self.key], args=[self.rpm / 60.0, self.burst]))
            if wait_ms == 0:
                return waited
            time.sleep(wait_ms / 1000)
            waited += wait_ms
