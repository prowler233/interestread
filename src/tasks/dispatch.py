"""通过 Redis 原子检查积压、背压和全局投递速率，不承载任务业务状态。"""
from typing import Literal

from pydantic import BaseModel


class DispatchDecision(BaseModel):
    allowed: bool
    reason: Literal["ready", "backpressure", "rate_limited"]
    queue_depth: int


# 与 Kombu Redis 默认的四级优先级列表一致；Lua 保证多个投递进程共享水位与速率。
ADMISSION_SCRIPT = """
local depth = 0
for i = 3, #KEYS do depth = depth + redis.call('LLEN', KEYS[i]) end
if ARGV[1] ~= '' then
    local high = tonumber(ARGV[1])
    local low = tonumber(ARGV[2])
    if depth >= high then redis.call('SET', KEYS[1], '1') end
    if redis.call('EXISTS', KEYS[1]) == 1 then
        if depth > low then return {0, 1, depth} end
        redis.call('DEL', KEYS[1])
    end
end
local stamp = redis.call('TIME')
local current = tonumber(stamp[1]) * 1000000 + tonumber(stamp[2])
local next_at = tonumber(redis.call('GET', KEYS[2]) or '0')
if current < next_at then return {0, 2, depth} end
local interval = math.ceil(1000000 / tonumber(ARGV[3]))
redis.call('SET', KEYS[2], string.format('%.0f', current + interval),
           'PX', math.max(1, math.ceil(interval / 1000) * 2))
return {1, 0, depth}
"""


class DispatchAdmission:
    def __init__(self, redis, settings):
        self.redis = redis
        self.settings = settings
        self.last_decision: DispatchDecision | None = None
        prefix = settings.queue_name + ":"
        queue = prefix + settings.queue_name
        self.keys = [prefix + "dispatch:paused", prefix + "dispatch:next",
                     queue, *[queue + "\x06\x16" + str(priority) for priority in (3, 6, 9)]]

    async def acquire(self):
        high = self.settings.queue_high_watermark
        low = self.settings.queue_low_watermark
        result = await self.redis.eval(ADMISSION_SCRIPT, len(self.keys), *self.keys,
            "" if high is None else high, "" if low is None else low,
            self.settings.dispatch_rate_per_second)
        self.last_decision = DispatchDecision(allowed=bool(result[0]),
            reason=("ready", "backpressure", "rate_limited")[result[1]], queue_depth=result[2])
        return self.last_decision
