"""公共正文处理。推理仅在本机运行，Redis 仅缓存可重新计算的数据。"""

import asyncio
import json
import logging
import re
import secrets
from functools import lru_cache
from html import unescape
from urllib.parse import parse_qsl
from weakref import WeakKeyDictionary

import numpy as np
from redis import Redis, RedisError
from sqlalchemy import select

from config.api_settings import QueueSettings
from src.db import news_archive as archive
from src.db.failures import ProcessingError
from src.db.tables import news_items
from src.news.parse import SourceError, _html_text, normalize_url
from src.tracing import log_event

logger = logging.getLogger(__name__)


def clean(value):
    value = re.sub(r"(?is)<(script|style|noscript)\b[^>]*>.*?</\1\s*>", " ", value)
    return " ".join(unescape(re.sub(r"</?[a-zA-Z][^>]*>", " ", value)).replace("\x00", "").split())


def chunks(text):
    if not text:
        return []
    parts = []
    for start in range(0, len(text), 336):
        parts.append(text[start : start + 384])
        if start + 384 >= len(text):
            break
    if len(text) > 384:
        # 末段短句容易被长篇背景淹没，另保留结尾独立句。
        tail = re.split(r"[。！？!?]", text.rstrip("。！？!?"))[-1].strip()
        if 8 <= len(tail) < 100 and tail not in parts:
            parts.append(tail)
    return parts


@lru_cache
def model():
    import onnxruntime as ort
    from tokenizers import Tokenizer

    path = archive.ROOT / ".state/bge"
    tokenizer = Tokenizer.from_file(str(path / "tokenizer.json"))
    tokenizer.enable_truncation(max_length=512)
    tokenizer.enable_padding()
    options = ort.SessionOptions()
    options.intra_op_num_threads = 2
    return tokenizer, ort.InferenceSession(
        str(path / "model.onnx"), options, providers=["CPUExecutionProvider"]
    )


def encode(texts):
    tokenizer, network = model()
    encoded = tokenizer.encode_batch(texts)
    inputs = {
        key: np.asarray([getattr(e, attr) for e in encoded], dtype=np.int64)
        for key, attr in (
            ("input_ids", "ids"),
            ("attention_mask", "attention_mask"),
            ("token_type_ids", "type_ids"),
        )
    }
    values = network.run(None, inputs)[0][:, 0, :].copy()
    return values / np.maximum(np.linalg.norm(values, axis=1, keepdims=True), 1e-9)


def cached(client, prefix, values, compute, dump, load):
    values = list(dict.fromkeys(values))
    result = {}
    for start in range(0, len(values), 16):
        batch = values[start : start + 16]
        keys = {v: prefix + archive.digest(v) for v in batch}
        try:
            stored = client.mget(list(keys.values()))
        except RedisError:
            stored = [None] * len(batch)
        missing = []
        for value, raw in zip(batch, stored):
            if raw is None:
                missing.append(value)
            else:
                result[value] = load(raw)
        if missing:
            with client.pipeline(transaction=False) as pipe:
                for v, data in zip(missing, compute(missing), strict=True):
                    result[v] = data
                    pipe.setex(keys[v], 86400, dump(data))
                try:
                    pipe.execute()
                except RedisError:
                    pass
    return result


def rank(items, owner, run_id, groups, threshold, excludes=(), *, require_body=False, details=False):
    cfg = QueueSettings()
    prefix = f"{cfg.queue_name}:bge-small-zh-v1.5:q8:2:{owner}:"
    words = list(dict.fromkeys(w for terms in groups.values() for w in terms))
    bodies = [clean(i.content) for i in items]
    texts = [
        body or clean(i.source_excerpt) or i.title.strip() or str(i.url) for body, i in zip(bodies, items)
    ]
    with Redis.from_url(cfg.redis_url.get_secret_value(), socket_timeout=2) as client:
        parts = cached(
            client,
            prefix + "chunks:",
            texts,
            lambda batch: [chunks(t) for t in batch],
            json.dumps,
            json.loads,
        )
        vectors = cached(
            client,
            prefix + "vectors:",
            words + [p for t in texts for p in parts[t]],
            encode,
            lambda a: a.tobytes(),
            lambda b: np.frombuffer(b, np.float32),
        )
    keywords = np.stack([vectors[w] for w in words])
    query = archive.digest(json.dumps([groups, threshold, excludes], ensure_ascii=False))
    records, results, seen = [], [], set()
    detail_rows = []
    for item, body, text in zip(items, bodies, texts):
        blocks = parts[text]
        scores = np.stack([vectors[p] for p in blocks]) @ keywords.T
        maxima = dict(zip(words, scores.max(axis=0).tolist()))
        matches = {key: max(maxima[w] for w in terms) for key, terms in groups.items()}
        tags = [key for key, v in matches.items() if v >= threshold]
        exclude_hit = any(x.casefold() in (item.title + " " + text).casefold() for x in excludes)
        matched_tags = list(tags)
        if exclude_hit:
            tags = []
        url = normalize_url(str(item.url))
        key = archive.digest(body) if len(body) >= 100 else url
        duplicate = url in seen or key in seen
        missing_body = require_body and not body
        if duplicate or missing_body:
            tags = []
        if tags:
            seen.update((url, key))
        best = int(scores.max(axis=1).argmax())
        records.append(
            dict(
                owner=str(owner),
                run=str(run_id),
                url=archive.digest(url),
                query=query,
                raw=item.model_dump_json(),
                result=json.dumps(
                    dict(
                        scores=matches,
                        tags=tags,
                        threshold=threshold,
                        block=best,
                        duplicate=duplicate,
                        keywords=groups,
                        has_body=bool(body),
                    ),
                    ensure_ascii=False,
                ),
            )
        )
        results.append(
            (
                item.model_copy(update={"content": body, "source_excerpt": clean(item.source_excerpt)}),
                tags,
                blocks[best],
                float(scores.max()),
            )
        )
        detail_rows.append({
            "matched_tags": matched_tags,
            "tags": list(tags),
            "duplicate": duplicate,
            "has_body": bool(body),
            "require_body": require_body,
            "exclude_hit": exclude_hit,
            "missing_body": missing_body,
            "score": max(matches.values()) if matches else 0.0,
        })
    archive.save(records)
    if not details:
        return results
    return results, detail_rows


async def hydrate(items, sessions, owner):
    needed = {normalize_url(str(i.url)) for i in items if not i.content.strip()}
    if not needed:
        return items
    n = news_items.c
    async with sessions() as session:
        rows = await session.execute(
            select(n.normalized_url, n.content)
            .where(n.owner_id == owner, n.normalized_url.in_(needed), n.content != "", n.purged_at.is_(None))
            .order_by(n.last_seen_at)
        )
        saved = dict(rows.all())
    missing = needed - saved.keys()
    raw = await asyncio.to_thread(archive.lookup, owner, missing)
    return [
        i
        if i.content.strip()
        else i.model_copy(
            update={"content": saved.get(normalize_url(str(i.url)))
                    or raw.get(archive.digest(normalize_url(str(i.url)))) or ""}
        )
        for i in items
    ]


async def candidates(store, items, query):
    if not store.snapshot.get("semantic_v1") or not items:
        return items, {}
    items = await hydrate(items, store.sessions, store.owner_id)
    if not query or query == store.snapshot["question"]:
        query = store.snapshot.get("match_question") or store.snapshot["question"]
    ranked = await asyncio.to_thread(rank, items, store.owner_id, store.run_id, {"agent": [query]}, 0.5)
    kept = sorted((r for r in ranked if r[1]), key=lambda r: r[3], reverse=True)
    return [r[0] for r in kept], {str(r[0].url): r[2] for r in kept}


PUBLIC_CACHE_DEFAULT_TTL = 3600
PUBLIC_LOCK_DEFAULT_SECONDS = 15.0
PUBLIC_DOMAIN_CONCURRENCY_DEFAULT = 2
_SECRET_QUERY_KEYS = frozenset({
    "token", "key", "api_key", "apikey", "access_token", "password",
    "signature", "auth", "secret",
})
_PUBLIC_LOCAL_LOCKS = WeakKeyDictionary()
_PUBLIC_DOMAIN_SEMAPHORES = WeakKeyDictionary()


def public_content_cache_key(normalized_url: str, *, namespace: str | None = None) -> str:
    prefix = namespace or QueueSettings().queue_name
    return f"{prefix}:public_content:{archive.digest(normalized_url)}"


class PublicContentCache:
    """公开网页正文 Redis 缓存与分布式抓取锁；不可用时自动降级。"""

    def __init__(self, *, namespace: str | None = None):
        settings = QueueSettings()
        self.namespace = namespace or settings.queue_name
        self._redis_url = settings.redis_url.get_secret_value()
        self._client = None
        self.unavailable = False

    def _client_obj(self):
        if self._client is None:
            self._client = Redis.from_url(self._redis_url, socket_timeout=2, socket_connect_timeout=2)
        return self._client

    async def get(self, key):
        try:
            value = await asyncio.to_thread(self._client_obj().get, key)
            if isinstance(value, bytes):
                value = value.decode("utf-8")
            return value
        except (RedisError, OSError, ValueError):
            self.unavailable = True
            return None

    async def set(self, key, value, ttl):
        try:
            await asyncio.to_thread(self._client_obj().set, key, value, ex=max(1, int(ttl)))
            return True
        except (RedisError, OSError, ValueError):
            self.unavailable = True
            return False

    async def delete(self, key):
        try:
            await asyncio.to_thread(self._client_obj().delete, key)
            return True
        except (RedisError, OSError, ValueError):
            self.unavailable = True
            return False

    async def acquire(self, key, token, milliseconds):
        try:
            return bool(await asyncio.to_thread(
                self._client_obj().set, key, token, nx=True, px=max(1, int(milliseconds))))
        except (RedisError, OSError, ValueError):
            self.unavailable = True
            return None

    async def release(self, key, token):
        script = "if redis.call('get',KEYS[1]) == ARGV[1] then return redis.call('del',KEYS[1]) else return 0 end"
        try:
            await asyncio.to_thread(self._client_obj().eval, script, 1, key, token)
        except (RedisError, OSError, ValueError):
            self.unavailable = True

    async def close(self):
        if self._client is not None:
            try:
                await asyncio.to_thread(self._client.close)
            except Exception:
                pass
            self._client = None


async def clear_public_content_cache(urls, *, namespace: str | None = None):
    cache = PublicContentCache(namespace=namespace)
    try:
        for url in urls:
            key = public_content_cache_key(normalize_url(str(url)), namespace=cache.namespace)
            await cache.delete(key)
            await cache.delete(key + ":lock")
    finally:
        await cache.close()


def _local_lock(loop, key):
    locks = _PUBLIC_LOCAL_LOCKS.setdefault(loop, {})
    return locks.setdefault(key, asyncio.Lock())


def _domain_semaphore(loop, host, limit):
    table = _PUBLIC_DOMAIN_SEMAPHORES.setdefault(loop, {})
    semaphore = table.get(host)
    if semaphore is None:
        semaphore = asyncio.Semaphore(max(1, int(limit)))
        table[host] = semaphore
    return semaphore


def _cache_eligible(url) -> bool:
    if getattr(url, "username", None) or getattr(url, "password", None):
        return False
    port = getattr(url, "port", None)
    if port is not None and port not in (80, 443):
        return False
    try:
        from urllib.parse import urlsplit
        query = urlsplit(str(url)).query
        if any(key.casefold() in _SECRET_QUERY_KEYS for key, _ in parse_qsl(query, keep_blank_values=True)):
            return False
    except ValueError:
        return False
    return True


async def _download_public_text(normalized, url, crawl, download_feed):
    host = (getattr(url, "host", None) or "").lower()
    limit = int(getattr(crawl, "public_content_domain_concurrency", PUBLIC_DOMAIN_CONCURRENCY_DEFAULT) or 1)
    semaphore = _domain_semaphore(asyncio.get_running_loop(), host, limit)
    async with semaphore:
        data, _, _ = await download_feed(normalized, crawl)
    if b"\x00" in data:
        raise SourceError("页面包含二进制内容，无法提取正文")
    text = _html_text(data.decode("utf-8", "replace"))
    if not text.strip():
        raise SourceError("页面未返回可用正文")
    return text


async def fetch_public_page(url, crawl, download_feed, *, cache=None, namespace=None):
    """校验公开地址后按规范化 URL 复用公开正文，并发时只发起一次抓取。"""
    from src.service.content_service import public_url
    if not hasattr(url, "host"):
        from pydantic import HttpUrl, TypeAdapter
        url = TypeAdapter(HttpUrl).validate_python(str(url))
    public_url(url)
    normalized = normalize_url(str(url))
    ttl = int(getattr(crawl, "public_content_cache_ttl", PUBLIC_CACHE_DEFAULT_TTL) or 0)
    lock_seconds = float(getattr(crawl, "public_content_lock_seconds", PUBLIC_LOCK_DEFAULT_SECONDS) or 15)
    own_cache = False
    if ttl > 0 and cache is None:
        try:
            cache = PublicContentCache(namespace=namespace)
            own_cache = True
        except Exception:
            cache = None
    try:
        if ttl <= 0 or not _cache_eligible(url) or cache is None:
            return await _download_public_text(normalized, url, crawl, download_feed)
        key = public_content_cache_key(normalized, namespace=cache.namespace)
        loop = asyncio.get_running_loop()
        async with _local_lock(loop, key):
            cached = await cache.get(key)
            if cached is not None:
                return cached
            lock_key = key + ":lock"
            token = secrets.token_hex(16)
            acquired = await cache.acquire(lock_key, token, max(1, int(lock_seconds * 1000)))
            if acquired:
                try:
                    cached = await cache.get(key)
                    if cached is not None:
                        return cached
                    text = await _download_public_text(normalized, url, crawl, download_feed)
                    await cache.set(key, text, ttl)
                    return text
                finally:
                    await cache.release(lock_key, token)
            if acquired is None:
                return await _download_public_text(normalized, url, crawl, download_feed)
            # 另一个进程正在抓取同一公开 URL：等待其写入缓存，超时后回落独立抓取。
            deadline = loop.time() + lock_seconds
            while loop.time() < deadline:
                await asyncio.sleep(0.05)
                cached = await cache.get(key)
                if cached is not None:
                    return cached
            return await _download_public_text(normalized, url, crawl, download_feed)
    finally:
        if own_cache and cache is not None:
            await cache.close()


async def workflow_bodies(items, sessions, owner, crawl, check, on_error=None):
    """先批量查库/归档/公开缓存；同一批内每个规范化 URL 最多补取一次，并上报失败。"""
    from src.db.database import ExecutionLost
    from src.news.collect import failure_reason, read_platform_detail
    from src.news.public_feed import download_feed
    from src.service.content_service import public_url

    items = await hydrate(items, sessions, owner)
    sources = {s.id: s for s in crawl.iter_sources() if s.enabled}
    bodies = {}
    pending = {}
    for index, item in enumerate(items):
        key = normalize_url(str(item.url))
        if item.content.strip():
            bodies[key] = item.content
        else:
            pending.setdefault(key, []).append((index, item))
    semaphore = asyncio.Semaphore(crawl.concurrency)
    try:
        cache = PublicContentCache()
    except Exception:
        cache = None

    def detail_source(item):
        source = sources.get(item.source)
        detail = getattr(source, "detail", None)
        if detail and item.url.host in detail.url_hosts:
            return source, detail
        return None, None

    async def fetch(key, group):
        async with semaphore:
            try:
                await check()
            except ExecutionLost:
                raise
            representative = next((item for _, item in group if detail_source(item)[0] is not None), group[0][1])
            url = representative.url
            source, detail = detail_source(representative)
            try:
                public_url(url)
                if source is not None and detail is not None:
                    # 授权详情可能包含登录态/私人内容，绝不读取或写入跨用户公开缓存。
                    bodies[key] = (await read_platform_detail(crawl, source, str(url))).content
                else:
                    bodies[key] = await fetch_public_page(url, crawl, download_feed, cache=cache)
            except ExecutionLost:
                raise
            except Exception as exc:
                reason = failure_reason(exc)
                log_event(logger, logging.WARNING, "content_fetch_failed",
                          source_id=representative.source, error_type=type(exc).__name__)
                if on_error is not None:
                    await on_error(ProcessingError(
                        stage="content", source_id=representative.source,
                        item_positions=[index + 1 for index, _ in group],
                        error_type=type(exc).__name__, reason=reason, key=f"content:{key}"))

    try:
        async with asyncio.TaskGroup() as group:
            for key, entries in pending.items():
                group.create_task(fetch(key, entries))
    finally:
        if cache is not None:
            await cache.close()
    return [i.model_copy(update={"content": bodies.get(normalize_url(str(i.url)), "")}) for i in items]
