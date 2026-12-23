"""按分析会话隔离 Redis 候选；正式资讯只在最终提交时写入业务表。"""

from redis.asyncio import Redis
from redis.exceptions import RedisError
from pydantic import Field

from src.tasks.settings import QueueSettings
from src.analysis.agent.models import StrictModel
from src.news.models import NewsItem
from src.news.identity import item_identity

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
                pipe.hsetnx(self.prefix, key, batch.model_dump_json(exclude_none=True, exclude_defaults=True))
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


class PayloadCache(CandidateCache):
    """设备原始回传只存 Redis，数据库仅存完成状态和缓存引用。"""

    def __init__(self, session_id):
        # Device results are referenced by durable DB jobs and may outlive a long
        # user pause. Redis uses AOF + noeviction for these run payloads.
        super().__init__(session_id, ttl=0)

    async def save(self, key, payload):
        import json
        cache_key = f"{self.prefix}:payload:{key}"
        async def write(client):
            value = json.dumps(payload, ensure_ascii=False)
            if self.ttl:
                return await client.set(cache_key, value, ex=self.ttl)
            return await client.set(cache_key, value)
        await self._call(write)
        return {"ok": payload.get("ok", False), "cache_key": cache_key,
                **({"trace_id": payload["trace_id"]} if payload.get("trace_id") else {}),
                **({"error_code": payload["error_code"]} if payload.get("error_code") else {}),
                **({"failure_code": payload["failure_code"]} if payload.get("failure_code") else {})}

    async def clear(self):
        async def remove(client):
            async for key in client.scan_iter(f"{self.prefix}:payload:*"):
                await client.delete(key)
        await self._call(remove)

    @staticmethod
    async def resolve(payload):
        return (await PayloadCache.resolve_many([payload]))[0]

    @staticmethod
    async def resolve_many(payloads):
        """一个设备批次只往返 Redis 一次，保留顺序、内联结果及过期错误码。"""
        import json
        results = list(payloads)
        references = [(index, payload) for index, payload in enumerate(results)
                      if payload and "cache_key" in payload]
        if references:
            values = await PayloadCache("device")._call(
                lambda client: client.mget([payload["cache_key"] for _, payload in references]))
            for (index, payload), raw in zip(references, values, strict=True):
                results[index] = json.loads(raw) if raw else {
                    "ok": False, "failure_code": "cache_expired",
                    **({"error_code": payload["error_code"]} if payload.get("error_code") else {})}
        return results
