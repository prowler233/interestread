"""公共正文处理。推理仅在本机运行，Redis 仅缓存可重新计算的数据。"""

import asyncio
import json
import logging
import os
import re
import threading
from time import perf_counter
from collections import Counter
from dataclasses import dataclass
from functools import lru_cache
from html import unescape
from pathlib import Path

import numpy as np
from redis import Redis, RedisError
from sqlalchemy import func, select

from config.api_settings import QueueSettings
from config.semantic_settings import SemanticSettings
from src.db import news_archive as archive
from src.db.failures import ProcessingError
from src.db.tables import news_items
from src.news.parse import SourceError, _html_text, normalize_url
from src.tracing import log_event, log_exception_once, redact
from src.service.workflow_stage_service import DevicePending


@lru_cache(maxsize=8)
def _redis_pool(pid, url):
    """按进程和地址复用同步连接池，避免跨 Celery fork 或 asyncio 事件循环共享连接。"""
    from redis import ConnectionPool
    return ConnectionPool.from_url(url, socket_timeout=2, socket_connect_timeout=2, max_connections=64)


def redis_client(url):
    return Redis(connection_pool=_redis_pool(os.getpid(), url))

logger = logging.getLogger(__name__)
_INFERENCE_LOCK = threading.Lock()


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


@dataclass(frozen=True)
class ModelBundle:
    tokenizer: object
    session: object
    input_names: tuple[str, ...]
    output_names: tuple[str, ...]
    version: str
    kind: str


@lru_cache
def model_bundle():
    """优先加载 BGE-M3 多语言多向量 ONNX；文件缺失时保留中文旧模型回退。"""
    import onnxruntime as ort
    from tokenizers import Tokenizer

    config = SemanticSettings()
    model_path, tokenizer_path = Path(config.model_path), Path(config.tokenizer_path)
    if model_path.exists() and tokenizer_path.exists():
        version, kind = config.model_version, "bge-m3"
    else:
        base = archive.ROOT / ".state/bge"
        model_path, tokenizer_path = base / "model.onnx", base / "tokenizer.json"
        version, kind = "bge-small-zh-v1.5-q8-v2", "legacy"
    tokenizer = Tokenizer.from_file(str(tokenizer_path))
    tokenizer.enable_truncation(max_length=512)
    tokenizer.enable_padding()
    options = ort.SessionOptions()
    # 每个 Celery 执行进程只保留一份模型；推理串行并使用有界 ONNX 线程。
    options.intra_op_num_threads = int(config.onnx_threads)
    options.inter_op_num_threads = 1
    options.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
    session = ort.InferenceSession(str(model_path), options, providers=["CPUExecutionProvider"])
    return ModelBundle(
        tokenizer=tokenizer, session=session,
        input_names=tuple(item.name for item in session.get_inputs()),
        output_names=tuple(item.name for item in session.get_outputs()),
        version=version, kind=kind,
    )


def model():
    """兼容旧调用：返回 tokenizer 与 ONNX session。"""
    bundle = model_bundle()
    return bundle.tokenizer, bundle.session


def _run(texts):
    bundle = model_bundle()
    encoded = bundle.tokenizer.encode_batch(texts)
    arrays = {
        "input_ids": np.asarray([item.ids for item in encoded], dtype=np.int64),
        "attention_mask": np.asarray([item.attention_mask for item in encoded], dtype=np.int64),
        "token_type_ids": np.asarray([item.type_ids for item in encoded], dtype=np.int64),
    }
    inputs = {name: arrays[name] for name in bundle.input_names if name in arrays}
    with _INFERENCE_LOCK:
        return bundle, encoded, bundle.session.run(None, inputs)


def _vector_outputs(bundle, outputs):
    named = {name.lower(): (name, value) for name, value in zip(bundle.output_names, outputs)}
    dense = next((value for name, value in named.values() if "dense" in name.lower()), None)
    sparse = next((value for name, value in named.values() if "sparse" in name.lower()), None)
    if dense is None:
        arrays = [value for value in outputs if len(np.shape(value)) == 2]
        dense = max(arrays, key=lambda value: np.shape(value)[-1]) if arrays else None
    if sparse is None:
        sparse = next((value for value in outputs
                       if len(np.shape(value)) == 3 and np.shape(value)[-1] == 1), None)
    if sparse is not None and len(np.shape(sparse)) == 3:
        sparse = np.squeeze(sparse, axis=-1)
    return dense, sparse


def encode_dense(texts):
    if not texts:
        return np.zeros((0, 1024), dtype=np.float32)
    bundle, _, outputs = _run(texts)
    return _dense_output(bundle, outputs)


def _dense_output(bundle, outputs):
    if bundle.kind == "bge-m3":
        dense, _ = _vector_outputs(bundle, outputs)
        values = np.asarray(dense, dtype=np.float32)
    else:
        values = outputs[0][:, 0, :].copy()
    return values / np.maximum(np.linalg.norm(values, axis=1, keepdims=True), 1e-9)


def encode(texts):
    """稠密向量编码；保留旧名称以兼容既有缓存和调用。"""
    return encode_dense(texts)


_SPARSE_TOKEN = re.compile(r"[A-Za-z0-9_]+|[\u3400-\u9fff]")


def _lexical_sparse(texts):
    """无稀疏输出时使用可复现的词频稀疏向量（仅作为旧模型回退）。"""
    result = []
    for text in texts:
        tokens = [token.casefold() for token in _SPARSE_TOKEN.findall(text or "")]
        cjk = "".join(token for token in tokens if len(token) == 1 and "\u3400" <= token <= "\u9fff")
        grams = [cjk[i:i + 2] for i in range(max(0, len(cjk) - 1))]
        counts = Counter([*(f"w:{t}" for t in tokens), *(f"g:{g}" for g in grams)])
        result.append({key: float(1 + __import__("math").log(count)) for key, count in counts.items()})
    return result


def encode_sparse(texts):
    """稀疏词权重向量：BGE-M3 使用模型 token 权重，旧模型回退到词频向量。"""
    if not texts:
        return []
    bundle, encoded, outputs = _run(texts)
    return _sparse_output(texts, bundle, encoded, outputs)


def _sparse_output(texts, bundle, encoded, outputs):
    if bundle.kind == "bge-m3":
        _, sparse = _vector_outputs(bundle, outputs)
        if sparse is not None:
            tokenizer = bundle.tokenizer
            unused = {
                tokenizer.token_to_id(token) for token in
                ("<s>", "</s>", "<pad>", "<unk>", "<mask>")
            }
            unused.discard(None)
            result = []
            for encoding, weights in zip(encoded, sparse, strict=True):
                row = {}
                for token_id, weight in zip(encoding.ids, np.asarray(weights).tolist()):
                    if token_id in unused or weight <= 0:
                        continue
                    key = str(int(token_id))
                    row[key] = max(row.get(key, 0.0), float(weight))
                result.append(row)
            return result
    return _lexical_sparse(texts)


def sparse_cosine(left, right):
    """稀疏词权重向量的 L2 余弦相似度，归一化到 [0, 1]。"""
    if not left or not right:
        return 0.0
    dot = sum(weight * right.get(key, 0.0) for key, weight in left.items())
    if dot <= 0:
        return 0.0
    left_norm = sum(weight * weight for weight in left.values()) ** 0.5
    right_norm = sum(weight * weight for weight in right.values()) ** 0.5
    return max(0.0, min(1.0, dot / max(left_norm * right_norm, 1e-9)))


def fuse_scores(dense_score, sparse_score, dense_weight=None, sparse_weight=None):
    """归一化稠密/稀疏分数后按配置权重融合，默认稠密 0.6、稀疏 0.4。"""
    config = SemanticSettings()
    dense = config.dense_weight if dense_weight is None else float(dense_weight)
    sparse = config.sparse_weight if sparse_weight is None else float(sparse_weight)
    if dense <= 0 or sparse <= 0:
        raise ValueError("稠密与稀疏权重都必须大于 0，两种向量必须共同参与评分")
    return (dense * float(dense_score) + sparse * float(sparse_score)) / (dense + sparse)


def cached(client, prefix, values, compute, dump, load, ttl=86400):
    values = list(dict.fromkeys(values))
    result = {}
    for start in range(0, len(values), 8):
        batch = values[start : start + 8]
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
                    pipe.setex(keys[v], ttl, dump(data))
                try:
                    pipe.execute()
                except RedisError:
                    pass
    return result


def rank(items, owner, run_id, groups, threshold, excludes=(), *, require_body=False, details=False,
         topic_groups=None, dense_weight=None, sparse_weight=None, seen=None):
    cfg = QueueSettings()
    semantic = SemanticSettings()
    bundle = model_bundle()
    dense_weight = semantic.dense_weight if dense_weight is None else float(dense_weight)
    sparse_weight = semantic.sparse_weight if sparse_weight is None else float(sparse_weight)
    if dense_weight <= 0 or sparse_weight <= 0:
        raise ValueError("稠密与稀疏权重都必须大于 0，两种向量必须共同参与评分")
    prefix = f"{cfg.queue_name}:semantic:{bundle.version}:{owner}:"
    words = list(dict.fromkeys(w for terms in groups.values() for w in terms))
    bodies = [clean(i.content) for i in items]
    texts = [
        body or clean(i.source_excerpt) or i.title.strip() or str(i.url) for body, i in zip(bodies, items)
    ]
    with redis_client(cfg.redis_url.get_secret_value()) as client:
        parts = cached(
            client,
            prefix + "chunks:",
            texts,
            lambda batch: [chunks(t) for t in batch],
            json.dumps,
            json.loads,
            ttl=semantic.vector_cache_ttl,
        )
        vector_values = words + [p for t in texts for p in parts[t]]
        # BGE-M3 一次前向同时产出两种向量，保留原有分开的缓存键与部分命中语义。
        paired = {}

        def dense_batch(texts):
            if getattr(bundle, "kind", None) != "bge-m3":
                return encode_dense(texts)
            model_info, encoded, outputs = _run(texts)
            paired.update(zip(texts, _sparse_output(texts, model_info, encoded, outputs), strict=True))
            return _dense_output(model_info, outputs)

        def sparse_batch(texts):
            missing = [t for t in texts if t not in paired]
            if missing:
                paired.update(zip(missing, encode_sparse(missing), strict=True))
            return [paired[t] for t in texts]

        dense_vectors = cached(
            client,
            prefix + "dense:vectors:",
            vector_values,
            dense_batch,
            lambda a: a.tobytes(),
            lambda b: np.frombuffer(b, np.float32),
            ttl=semantic.vector_cache_ttl,
        )
        sparse_vectors = cached(
            client,
            prefix + "sparse:vectors:",
            vector_values,
            sparse_batch,
            json.dumps,
            json.loads,
            ttl=semantic.vector_cache_ttl,
        )
    keyword_dense = np.stack([dense_vectors[w] for w in words]).astype(np.float32)
    keyword_sparse = [sparse_vectors[w] for w in words]
    weight_total = dense_weight + sparse_weight
    query = archive.digest(json.dumps([
        groups, topic_groups or {}, threshold, excludes,
        round(dense_weight, 6), round(sparse_weight, 6), bundle.version,
    ], ensure_ascii=False))
    records, results = [], []
    if seen is None:
        seen = set()
    detail_rows = []
    for item, body, text in zip(items, bodies, texts):
        blocks = parts[text]
        block_dense = np.stack([dense_vectors[p] for p in blocks]).astype(np.float32)
        # 余弦相似度 [-1,1] 线性归一化到 [0,1]，再与 [0,1] 的稀疏余弦加权融合。
        dense_matrix = np.clip((block_dense @ keyword_dense.T + 1.0) / 2.0, 0.0, 1.0)
        sparse_matrix = np.asarray([
            [sparse_cosine(keyword_sparse[index], sparse_vectors[p]) for index in range(len(words))]
            for p in blocks
        ], dtype=np.float32)
        fused_matrix = (dense_weight * dense_matrix + sparse_weight * sparse_matrix) / weight_total
        dense_max = dict(zip(words, dense_matrix.max(axis=0).tolist()))
        sparse_max = dict(zip(words, sparse_matrix.max(axis=0).tolist()))
        maxima = dict(zip(words, fused_matrix.max(axis=0).tolist()))
        matches = {key: max(maxima[w] for w in terms) for key, terms in groups.items()}
        dense_matches = {key: max(dense_max[w] for w in terms) for key, terms in groups.items()}
        sparse_matches = {key: max(sparse_max[w] for w in terms) for key, terms in groups.items()}
        topic_scores, topic_dense, topic_sparse = {}, {}, {}
        for topic_key, section_keys in (topic_groups or {}).items():
            present = [key for key in section_keys if key in matches]
            if present:
                topic_scores[topic_key] = max(matches[key] for key in present)
                topic_dense[topic_key] = max(dense_matches[key] for key in present)
                topic_sparse[topic_key] = max(sparse_matches[key] for key in present)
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
        best = int(fused_matrix.max(axis=1).argmax())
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
                        dense_scores=dense_matches,
                        sparse_scores=sparse_matches,
                        topic_scores=topic_scores,
                        dense_weight=dense_weight,
                        sparse_weight=sparse_weight,
                        model_version=bundle.version,
                        threshold=threshold,
                        tags=tags,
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
                float(fused_matrix.max()),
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
            "dense_scores": dense_matches,
            "sparse_scores": sparse_matches,
            "topic_scores": topic_scores,
            "topic_dense_scores": topic_dense,
            "topic_sparse_scores": topic_sparse,
            "dense_weight": dense_weight,
            "sparse_weight": sparse_weight,
            "model_version": bundle.version,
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
    ranked = await asyncio.to_thread(
        rank, items, store.owner_id, store.run_id, {"agent": [query]},
        SemanticSettings().default_threshold,
    )
    kept = sorted((r for r in ranked if r[1]), key=lambda r: r[3], reverse=True)
    return [r[0] for r in kept], {str(r[0].url): r[2] for r in kept}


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
        return f"{self.namespace}:user_content:{owner}:{archive.digest(normalized_url)}"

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
                self._client_obj().set, key, json.dumps(page, ensure_ascii=False),
                ex=max(1, int(ttl)),
            )
            return True
        except (RedisError, OSError, ValueError, TypeError):
            return False

    async def close(self):
        if self._client is not None:
            try:
                await asyncio.to_thread(self._client.close)
            except Exception:
                pass
            self._client = None


async def clear_user_content_cache(owner, urls, *, namespace: str | None = None):
    cache = UserContentCache(namespace=namespace)
    try:
        for url in urls:
            key = cache.key(owner, normalize_url(str(url)))
            try:
                await asyncio.to_thread(cache._client_obj().delete, key)
            except (RedisError, OSError, ValueError):
                pass
    finally:
        await cache.close()


def _apply_page(item, page):
    if not page or not page.get("content"):
        return item
    updates = {"content": str(page["content"])}
    for field in ("title", "author", "source_excerpt"):
        if page.get(field):
            updates[field] = str(page[field])
    if page.get("published_at"):
        from src.news.parse import _published_at
        published = _published_at(page["published_at"])
        if published is not None:
            updates["published_at"] = published
    return item.model_copy(update=updates)


async def _server_public_page(url, crawl):
    from src.news.public_feed import download_feed
    normalized = normalize_url(str(url))
    data, _, _ = await download_feed(normalized, crawl)
    if b"\x00" in data:
        raise SourceError("页面包含二进制内容，无法提取正文")
    text = _html_text(data.decode("utf-8", "replace"))
    if not text.strip():
        raise SourceError("页面未返回可用正文")
    return {"title": "", "url": normalized, "content": text,
            "author": "", "source_excerpt": text[:2000], "published_at": ""}


async def workflow_bodies(items, sessions, owner, crawl, check, on_error=None, *,
                          allow_server_fallback=None, history_min_chars=None, on_ready=None, gate=None, on_deferred=None):
    """正文顺序：本轮 URL 去重 → 个人 Redis → 当前用户 PostgreSQL 历史 → 本机 Worker。

    用户任务不回退服务器抓取；仅旧的非流式兼容路径可显式允许服务器回退。
    """
    from src.db.database import ExecutionLost
    from src.news.collect import failure_reason, read_platform_detail
    from src.service import device_service
    from src.service.content_service import public_url

    if allow_server_fallback is None:
        allow_server_fallback = owner is None
    min_chars = int(history_min_chars if history_min_chars is not None
                    else getattr(crawl, "history_min_content_chars", 1) or 1)
    min_chars = max(1, min_chars)
    ttl = int(getattr(crawl, "user_content_cache_ttl", 3600) or 3600)
    sources = {s.id: s for s in crawl.iter_sources() if s.enabled}
    bodies = {}
    pending = {}
    seen = set()
    for index, item in enumerate(items):
        key = normalize_url(str(item.url))
        if item.content.strip():
            bodies[key] = {"content": item.content, "title": item.title}
        else:
            if key not in seen:
                seen.add(key)
                pending[key] = []
            pending[key].append((index, item))
    semaphore = asyncio.Semaphore(max(1, int(getattr(crawl, "concurrency", 3) or 3)))
    fetch_gate = gate or semaphore
    try:
        cache = UserContentCache()
    except Exception:
        cache = None

    def detail_source(item):
        source = sources.get(item.source)
        detail = getattr(source, "detail", None)
        if detail and item.url.host in detail.url_hosts:
            return source, detail
        return None, None

    def page_for_history(key, representative, row):
        page = {
            "title": representative.title, "url": key, "content": row["content"],
            "author": row["author"] or "", "source_excerpt": row["source_excerpt"] or "",
            "published_at": row["published_at"].isoformat() if row["published_at"] else "",
        }
        return page

    try:
        if on_ready:
            for index, item in enumerate(items):
                key = normalize_url(str(item.url))
                if key in bodies:
                    await on_ready(index, _apply_page(item, bodies[key]))

        # 1. 本轮 Set 去重后的缓存查询：Redis 先查，未命中再批量查当前用户 PG 历史。
        async def cached_lookup(key):
            if cache is None:
                return
            async with semaphore:
                try:
                    page = await cache.get(owner, key)
                except Exception:
                    page = None
                if page is not None:
                    bodies[key] = page
                    if on_ready:
                        for index, item in pending[key]:
                            await on_ready(index, _apply_page(item, page))

        async with asyncio.TaskGroup() as group:
            for key in pending:
                if key not in bodies:
                    group.create_task(cached_lookup(key))

        misses = [key for key in pending if key not in bodies]
        if misses and sessions is not None:
            async with sessions() as session:
                conditions = [
                    news_items.c.normalized_url.in_(misses),
                    news_items.c.content != "", news_items.c.purged_at.is_(None),
                    news_items.c.filter_status == "kept",
                    func.length(func.btrim(news_items.c.content)) >= min_chars,
                ]
                conditions.append(news_items.c.owner_id.is_(None) if owner is None
                                  else news_items.c.owner_id == owner)
                rows = (await session.execute(select(
                    news_items.c.normalized_url, news_items.c.content, news_items.c.author,
                    news_items.c.source_excerpt, news_items.c.published_at,
                ).where(*conditions))).mappings().all()
            for row in rows:
                key = row["normalized_url"]
                if key not in pending:
                    continue
                page = page_for_history(key, pending[key][0][1], row)
                bodies[key] = page
                if on_ready:
                    for index, item in pending[key]:
                        await on_ready(index, _apply_page(item, page))
                if cache is not None:
                    await cache.set(owner, key, page, ttl)

        # 2. Redis 和 PG 历史都不完整/缺失时，再由当前用户的本机设备读取。
        async def fetch(key, group_entries):
            async with fetch_gate:
                attempt_started = perf_counter()
                # 分阶段任务在新建设备请求和提交时均校验执行权，另有独立心跳。
                if on_deferred is None:
                    await check()
                representative = next((item for _, item in group_entries
                                       if detail_source(item)[0] is not None), group_entries[0][1])
                url = representative.url
                source, detail = detail_source(representative)
                last_failure = None
                try:
                    public_url(url)
                    page = None
                    if source is not None and detail is not None:
                        item = await read_platform_detail(crawl, source, str(url))
                        page = {"title": item.title, "url": str(url), "content": item.content,
                                "author": item.author or "", "source_excerpt": item.source_excerpt,
                                "published_at": item.published_at.isoformat() if item.published_at else ""}
                    elif owner is not None and device_service.has_local_execution():
                        try:
                            page = await device_service.request_local_url(
                                crawl, str(url), timeout=getattr(crawl, "local_fetch_timeout", 15.0))
                        except (device_service.LocalFetchUnavailable,
                                device_service.LocalFetchFailed) as exc:
                            last_failure = exc
                    if page is None and allow_server_fallback:
                        try:
                            page = await _server_public_page(url, crawl)
                        except Exception as exc:
                            last_failure = exc
                    if page is None:
                        raise last_failure or SourceError("用户设备离线或未授权本机 URL 读取能力")
                    if cache is not None:
                        await cache.set(owner, key, page, ttl)
                    bodies[key] = page
                except (ExecutionLost, DevicePending):
                    raise
                except Exception as exc:
                    reason = failure_reason(exc)
                    context = {"component": "collector", "source_id": representative.source,
                               "items": len(group_entries), "reason": reason}
                    target = redact(str(url))
                    if not log_exception_once(
                        logger, "content_fetch_failed", exc, level=logging.WARNING,
                        stage="content", request_target=target,
                        duration_ms=round((perf_counter() - attempt_started) * 1000, 3),
                        retry_count=0,
                        context=context,
                    ):
                        log_event(logger, logging.WARNING, "content_fetch_failed",
                                  source_id=representative.source,
                                  error_type=type(exc).__name__, reason=reason,
                                  request_target=target)
                    if on_error is not None:
                        await on_error(ProcessingError(
                            stage="content", source_id=representative.source,
                            item_positions=[index + 1 for index, _ in group_entries],
                            error_type=type(exc).__name__, reason=reason, key=f"content:{key}"))

        async def resolve(key, entries):
            try:
                await fetch(key, entries)
            except DevicePending as pending_job:
                if on_deferred is None:
                    raise
                for index, item in entries:
                    on_deferred(index, item, pending_job.args[0] if pending_job.args else None)
                return
            if on_ready:
                for index, item in entries:
                    await on_ready(index, _apply_page(item, bodies.get(key)))

        async with asyncio.TaskGroup() as group:
            for key, entries in pending.items():
                if key not in bodies:
                    group.create_task(resolve(key, entries))
        if on_ready:
            return
    finally:
        if cache is not None:
            await cache.close()
    return [_apply_page(i, bodies.get(normalize_url(str(i.url)))) for i in items]
