"""按分析会话隔离 Redis 候选；正式资讯只在最终提交时写入业务表。"""

from redis.asyncio import Redis
from redis.exceptions import RedisError
from pydantic import Field

from config.api_settings import QueueSettings
from src.agent.models import StrictModel
from src.news.parse import NewsItem
from src.news.enrich import item_identity

CACHE_UNAVAILABLE = (RedisError, OSError, TimeoutError)


class CandidateBatch(StrictModel):
    items: list[NewsItem] = Field(default_factory=list)
    output: dict


class CandidateCache:
    def __init__(self, session_id, ttl=86400):
        self.prefix = f"{QueueSettings().queue_name}:candidates:{session_id}"
        self.ttl = ttl

    async def _call(self, operation):
        client = Redis.from_url(QueueSettings().redis_url.get_secret_value(), decode_responses=True,
                                socket_timeout=5, socket_connect_timeout=5)
        try:
            return await operation(client)
        finally:
            await client.aclose()

    async def batches(self):
        data = await self._call(lambda client: client.hgetall(self.prefix))
        return {key: CandidateBatch.model_validate_json(value) for key, value in data.items()}

    async def revision(self):
        """只读取不可变批次键，同样数量的不同批次也能区分。"""
        import hashlib
        import json
        keys = await self._call(lambda client: client.hkeys(self.prefix))
        return hashlib.sha256(json.dumps(sorted(keys)).encode()).hexdigest()

    async def put(self, key, batch):
        async def write(client):
            async with client.pipeline(transaction=True) as pipe:
                pipe.hsetnx(self.prefix, key, batch.model_dump_json())
                pipe.expire(self.prefix, self.ttl)
                pipe.hget(self.prefix, key)
                values = await pipe.execute()
                return CandidateBatch.model_validate_json(values[-1])
        return await self._call(write)

    async def items(self, *, owner_id=None):
        items = {}
        for batch in (await self.batches()).values():
            for item in batch.items:
                key = str(item_identity(item, owner_id))
                if key not in items or item.content.strip() or not items[key].content.strip():
                    items[key] = item
        return items

    async def clear(self):
        await self._call(lambda client: client.delete(self.prefix))
