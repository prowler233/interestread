"""跨进程请求限流和个人任务准入。任务计数以 MySQL 为准。"""
from datetime import timedelta
from hashlib import sha256

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import func, select

from src.tasks.settings import QueueSettings
from src.db.database import now
from src.db.tables import processing_runs as runs, users


class LimitExceeded(Exception):
    def __init__(self, message, retry_after):
        super().__init__(message)
        self.retry_after = max(1, int(retry_after))


class LimiterUnavailable(Exception):
    """限流后端不可用时拒绝放行。"""


async def check_rate(scope, subject, maximum, seconds=60):
    """从第一次请求开始计时，计数和首次设置 TTL 在同一事务内完成。"""
    try:
        config = QueueSettings()
        digest = sha256(str(subject).encode()).hexdigest()
        key = f"{config.queue_name}:api:{scope}:{digest}"
        async with Redis.from_url(config.redis_url.get_secret_value(), socket_connect_timeout=2,
                                  socket_timeout=2) as client:
            count, ttl = await client.eval("""
                local n = redis.call('INCR', KEYS[1])
                if n == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
                return {n, redis.call('TTL', KEYS[1])}
            """, 1, key, seconds)
    except (RedisError, OSError, ValueError):
        raise LimiterUnavailable from None
    if count > maximum:
        raise LimitExceeded("请求过于频繁，请稍后再试", ttl)


async def usage(session, owner_id, limits):
    stamp = now()
    midnight = stamp.replace(hour=0, minute=0, second=0, microsecond=0)
    active = runs.c.status.in_(("queued", "running"))
    today = runs.c.started_at >= midnight
    pending, daily = (await session.execute(select(func.count().filter(active), func.count().filter(today))
        .where(runs.c.owner_id == owner_id, active | today))).one()
    active_limit, daily_limit = (await session.execute(select(users.c.active_limit, users.c.daily_limit)
        .where(users.c.id == owner_id))).one()
    return {"active": pending, "active_limit": active_limit or limits.active_runs, "today": daily,
            "daily_limit": daily_limit or limits.daily_runs, "resets_at": midnight + timedelta(days=1),
            "requests_per_minute": limits.requests_per_minute}


async def user_usage(sessions, owner_id, limits):
    async with sessions() as session:
        return await usage(session, owner_id, limits)


async def check_admission(session, owner_id, limits, *, resumed=False):
    """写入后在同一事务内按用户串行核算，超额时连同任务和投递一起回滚。"""
    if owner_id is None or limits is None:
        return
    from src.db.mysql import transaction_lock
    await transaction_lock(session, f'admission:{owner_id}')
    counts = await usage(session, owner_id, limits)
    if not resumed and counts["today"] > counts["daily_limit"]:
        raise LimitExceeded("今日新任务已达上限", (counts["resets_at"] - now()).total_seconds())
    if counts["active"] > counts["active_limit"]:
        raise LimitExceeded("排队和执行中的任务已达上限", 5)
