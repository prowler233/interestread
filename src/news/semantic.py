"""公共正文处理。推理仅在本机运行，Redis 仅缓存可重新计算的数据。"""

import asyncio
import json
import re
from functools import lru_cache
from html import unescape

import numpy as np
from redis import Redis, RedisError
from sqlalchemy import select

from config.api_settings import QueueSettings
from src.db import news_archive as archive
from src.db.tables import news_items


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


def rank(items, owner, run_id, groups, threshold, excludes=(), *, require_body=False):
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
    for item, body, text in zip(items, bodies, texts):
        blocks = parts[text]
        scores = np.stack([vectors[p] for p in blocks]) @ keywords.T
        maxima = dict(zip(words, scores.max(axis=0).tolist()))
        matches = {key: max(maxima[w] for w in terms) for key, terms in groups.items()}
        tags = [key for key, v in matches.items() if v >= threshold]
        if any(x.casefold() in (item.title + " " + text).casefold() for x in excludes):
            tags = []
        url = str(item.url).split("#")[0]
        key = archive.digest(body) if len(body) >= 100 else url
        duplicate = url in seen or key in seen
        if duplicate or (require_body and not body):
            tags = []
        if tags:
            seen.update((url, key))
        best = int(scores.max(axis=1).argmax())
        records.append(
            dict(
                owner=str(owner),
                run=str(run_id),
                url=archive.digest(str(item.url)),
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
    archive.save(records)
    return results


async def hydrate(items, sessions, owner):
    urls = {str(i.url) for i in items if not i.content.strip()}
    if not urls:
        return items
    n = news_items.c
    async with sessions() as session:
        rows = await session.execute(
            select(n.url, n.content)
            .where(n.owner_id == owner, n.url.in_(urls), n.content != "", n.purged_at.is_(None))
            .order_by(n.last_seen_at)
        )
        saved = dict(rows.all())
    missing = urls - saved.keys()
    raw = await asyncio.to_thread(archive.lookup, owner, missing)
    return [
        i
        if i.content.strip()
        else i.model_copy(
            update={"content": saved.get(str(i.url)) or raw.get(archive.digest(str(i.url))) or ""}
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


async def workflow_bodies(items, sessions, owner, crawl, check):
    """先批量查库。同一批内每个缺失 URL 最多补取一次，复用现有公开地址校验。"""
    import httpx
    from src.news.collect import read_platform_detail
    from src.news.public_feed import download_feed
    from src.news.parse import _html_text
    from src.service.content_service import public_url

    items = await hydrate(items, sessions, owner)
    sources = {s.id: s for s in crawl.iter_sources() if s.enabled}
    bodies = {str(i.url): i.content for i in items if i.content.strip()}
    pending = {str(i.url): i for i in items if str(i.url) not in bodies}
    semaphore = asyncio.Semaphore(crawl.concurrency)

    async def fetch(url, item):
        async with semaphore:
            await check()
            source = sources.get(item.source)
            detail = getattr(source, "detail", None)
            try:
                public_url(item.url)
                if detail and item.url.host in detail.url_hosts:
                    bodies[url] = (await read_platform_detail(crawl, source, url)).content
                else:
                    data, _, _ = await download_feed(item.url, crawl)
                    if b"\x00" not in data:
                        bodies[url] = _html_text(data.decode("utf-8", "replace"))
            except (OSError, ValueError, httpx.HTTPError, TimeoutError):
                return

    async with asyncio.TaskGroup() as group:
        for url, item in pending.items():
            group.create_task(fetch(url, item))
    return [i.model_copy(update={"content": bodies.get(str(i.url), "")}) for i in items]
