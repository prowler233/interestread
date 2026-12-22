"""按账户隔离的 Redis 正文缓存，供 Agent 和资讯检索使用。"""
import asyncio
import json
import os
from hashlib import sha256
from functools import lru_cache

from redis import Redis, RedisError
from config.api_settings import QueueSettings
from src.news.identity import normalize_url


@lru_cache(maxsize=8)
def _redis_pool(pid, url):
    """按进程和地址复用同步连接池，避免跨 Celery fork 或 asyncio 事件循环共享连接。"""
    from redis import ConnectionPool
    return ConnectionPool.from_url(url, socket_timeout=2, socket_connect_timeout=2, max_connections=64)


def redis_client(url):
    return Redis(connection_pool=_redis_pool(os.getpid(), url))


async def hydrate(items, owner):
    cache = UserContentCache()
    try:
        pages = {key: await cache.get(owner, key) for key in
                 {normalize_url(str(item.url)) for item in items if not item.content.strip()}}
        return [item if item.content.strip() else item.model_copy(update={
            "content": (pages.get(normalize_url(str(item.url))) or {}).get("content", "")}) for item in items]
    finally:
        await cache.close()


class UserContentCache:
    """按用户隔离的网页正文缓存；Key 为 owner_id + 规范化 URL 哈希。"""

    def __init__(self, *, namespace: str | None = None):
        settings = QueueSettings()
        self.namespace = namespace or settings.queue_name
        self._redis_url = settings.redis_url.get_secret_value()
        self._client = None

    def _client_obj(self):
        if self._client is None:
            self._client = redis_client(self._redis_url)
        return self._client

    def key(self, owner, normalized_url):
        url_hash = sha256(normalized_url.encode()).hexdigest()
        return f"{self.namespace}:user_content:{owner}:{url_hash}"

    async def get(self, owner, normalized_url):
        key = self.key(owner, normalized_url)
        try:
            raw = await asyncio.to_thread(self._client_obj().get, key)
            if raw is None:
                return None
            if isinstance(raw, bytes):
                raw = raw.decode("utf-8")
            value = json.loads(raw)
            return value if isinstance(value, dict) and value.get("content") else None
        except (RedisError, OSError, ValueError, TypeError):
            return None

    async def set(self, owner, normalized_url, page, ttl):
        if int(ttl) <= 0:
            return False
        key = self.key(owner, normalized_url)
        try:
            await asyncio.to_thread(
                self._client_obj().set, key, json.dumps({**page, "url": normalized_url}, ensure_ascii=False),
                ex=max(1, int(ttl)),
            )
            return True
        except (RedisError, OSError, ValueError, TypeError):
            return False

    async def pages(self, owner):
        """只枚举本人当前缓存的正文，供 AI 检索；不读取迁移保留的旧版本。"""
        def read():
            client = self._client_obj()
            prefix = f"{self.namespace}:user_content:{owner}:"
            keys = [key for key in client.scan_iter(prefix + "*")
                    if len(key.decode() if isinstance(key, bytes) else key) == len(prefix) + 64]
            return client.mget(keys) if keys else []
        try:
            pages = [json.loads(raw) for raw in await asyncio.to_thread(read) if raw]
            return {page["url"]: page for page in pages if page.get("url") and page.get("content")}
        except (RedisError, OSError, ValueError, TypeError):
            return {}

    async def delete_urls(self, owner, normalized_urls):
        """删除指定资讯的正文缓存（含旧版本键）；清空资讯库后不留下可检索正文。"""
        keys = [self.key(owner, normalize_url(str(url))) + "*" for url in normalized_urls if url]
        if not keys:
            return 0

        def remove():
            client = self._client_obj()
            removed = 0
            for pattern in keys:
                matches = list(client.scan_iter(match=pattern))
                if matches:
                    removed += client.delete(*matches)
            return removed

        try:
            return await asyncio.to_thread(remove)
        except (RedisError, OSError, ValueError, TypeError):
            return 0

    async def close(self):
        if self._client is not None:
            try:
                await asyncio.to_thread(self._client.close)
            except Exception:
                pass
            self._client = None


async def cache_bodies(items, owner):
    """入库前仅缓存正文，覆盖不经过网页补取的 Feed / 平台正文。"""
    from config.crawl_settings import CrawlSettings
    items = [item for item in items if item.content.strip()]
    if not items:
        return
    ttl = CrawlSettings.load().user_content_cache_ttl
    if not ttl:
        return
    cache = UserContentCache()
    try:
        for item in items:
            page = {"title": item.title, "content": item.content}
            if not await cache.set(owner, normalize_url(str(item.url)), page, ttl):
                raise ConnectionError("正文缓存不可用，未提交资讯")
    finally:
        await cache.close()
