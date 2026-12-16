"""采集。按配置并发读取各来源，将原始响应交给解析器。

一个来源处理完成就交付有效资讯，并分别上报取数失败和解析失败。"""
import asyncio
from contextlib import nullcontext
import json
import logging
import re
from time import perf_counter
from collections import Counter
from datetime import datetime
from src.tracing import log_event, log_exception_once, redact
from typing import Literal

import httpx
from pydantic import BaseModel, ConfigDict, Field

from config.crawl_settings import CrawlSettings, NewsNowSource, RAJSource
from src.db.failures import ProcessingError
from src.service.workflow_stage_service import current_stage, DevicePending
from src.news.parse import (
    Channel, NewsItem, OpenCliAuthError, OpenCliError, ParseStats, SourceError,
    _published_at, normalize_url, parse_source,
)


class FetchFailed(Exception):
    def __init__(self, error: Exception, attempts: int):
        super().__init__()
        self.error = error
        self.attempts = attempts


async def _download(client, settings, url, **kwargs):
    for attempt in range(1, settings.retries + 2):
        try:
            async with client.stream("GET", url, **kwargs) as response:
                response.raise_for_status()
                body = bytearray()
                async for chunk in response.aiter_bytes():
                    body.extend(chunk)
                    if len(body) > settings.max_response_bytes:
                        raise SourceError("响应体超过大小限制")
                return bytes(body), str(response.url), attempt
        except (httpx.HTTPError, OSError, ValueError) as exc:
            retryable = isinstance(exc, httpx.TransportError) or (
                isinstance(exc, httpx.HTTPStatusError)
                and (exc.response.status_code == 429 or exc.response.status_code >= 500)
            )
            if not retryable or attempt > settings.retries:
                raise FetchFailed(exc, attempt) from exc
            await asyncio.sleep(min(2 ** (attempt - 1), 10))


async def _opencli(settings, source):
    query = (source.query or "").strip()
    if source.needs_query and not query:
        raise SourceError("OpenCLI 搜索来源缺少 query 配置")
    args = [query if arg == "{query}" else arg for arg in source.args]
    if source.limit_flag is not None:
        args.extend((source.limit_flag, str(source.limit)))
    return await _run_opencli(settings, source.site, source.command, *args, "-f", "json")


async def _run_opencli(settings, *args):
    process = await asyncio.create_subprocess_exec(
        "opencli", *args,
        stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )

    async def read(stream, limit, *, raise_on_limit):
        data = bytearray()
        if stream is None:
            return b""
        while chunk := await stream.read(65536):
            if len(data) + len(chunk) > limit:
                if raise_on_limit:
                    raise SourceError("OpenCLI 输出超过大小限制")
                data.extend(chunk[:max(0, limit - len(data))])
                continue
            data.extend(chunk)
        return bytes(data)

    try:
        async with asyncio.timeout(settings.platforms.timeout):
            output, error_output = await asyncio.gather(
                read(process.stdout, settings.max_response_bytes, raise_on_limit=True),
                read(process.stderr, 8192, raise_on_limit=False),
            )
            exit_code = await process.wait()
            if exit_code != 0:
                detail = error_output.decode("utf-8", "replace").strip()
                if re.search(
                    r"(?i)(not logged|未登录|请先登录|login required|sign in|unauthori[sz]ed|forbidden|"
                    r"401|403|auth.*(?:fail|expire)|登录.*(?:失效|过期))", detail,
                ):
                    raise OpenCliAuthError("OpenCLI 未登录或登录已失效")
                raise OpenCliError(f"OpenCLI 命令执行失败（退出码 {exit_code}）")
            return output
    finally:
        if process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.wait()


async def read_opencli_web(settings, url):
    """调用 OpenCLI 内置网页阅读，正文来自 stdout，不落文件。"""
    output = await _run_opencli(settings, "web", "read", "--url", str(url), "--stdout", "true",
                                "--download-images", "false", "--frames", "none", "--site-session", "ephemeral")
    header, separator, content = output.decode("utf-8").partition("\n\n---\n\n")
    if not header.startswith("# ") or not separator or not content.strip():
        raise SourceError("OpenCLI 网页阅读未返回可用正文")
    return content.strip()


async def read_platform_detail(settings, source, url):
    """复用 OpenCLI 执行器和资讯解析，只读取已配置的单个 URL 详情。"""
    detail = source.detail
    target = source.model_copy(update={
        "command": detail.command, "args": [url if arg == "{url}" else arg for arg in detail.args],
        "query": None, "limit_flag": None, "limit": 1, "title_limit": None,
        "fields": {**detail.fields, "title": "_interestread_title", "url": "_interestread_url"}})
    payload = json.loads(await _opencli(settings, target))
    data = payload.get("data") if isinstance(payload, dict) and payload.get("ok") is True else None
    rows = [data] if isinstance(data, dict) else data
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        raise SourceError("详情命令须返回单个成功条目")
    row = rows[0]
    if "url" in detail.fields and row.get(detail.fields["url"]) not in (None, "", url):
        raise SourceError("详情命令返回了不同 URL 的内容")
    payload = {"ok": True, "data": [{**row, "_interestread_title": url, "_interestread_url": url}]}
    items = parse_source(target, json.dumps(payload).encode(), None, stats=ParseStats())
    if not items or not items[0].content.strip():
        raise SourceError("详情命令未返回可用正文")
    return items[0]


def _news_from_local_items(source, local_items):
    """把本机 Worker 已解析的有界条目还原成服务器 NewsItem。"""
    channel = {"newsnow": "newsnow", "RAJ": "feed", "platforms": "opencli"}[source.adapter]
    result = []
    for value in local_items:
        try:
            published = _published_at(value.published_at) if value.published_at else None
            updated = _published_at(value.source_updated_at) if value.source_updated_at else None
            observed = datetime.fromisoformat(value.observed_at) if value.observed_at else None
            result.append(NewsItem(
                channel=channel, source=source.id, title=value.title, url=value.url,
                source_item_id=value.source_item_id, source_excerpt=value.source_excerpt,
                content=value.content, author=value.author or None, published_at=published,
                rank=value.rank, source_position=value.source_position,
                source_updated_at=updated, version_summary=value.version_summary,
                observed_at=observed,
            ))
        except (TypeError, ValueError) as exc:
            raise SourceError("本机设备返回的来源条目无效") from exc
    return result


async def fetch_source(client, settings, source, opencli_lock, *, local_collection=False) -> tuple[bytes | None, str | None, int, list | None]:
    """返回来源响应正文或本机已解析条目、实际响应地址和请求尝试次数。"""
    if isinstance(source, NewsNowSource):
        if local_collection:
            from src.service.device_service import request_local_http_collect
            return None, None, 1, await request_local_http_collect(settings, source)
        body, base, attempts = await _download(client, settings, str(settings.newsnow.api_url),
                                               params={"id": source.id}, headers=settings.newsnow.headers)
        return body, base, attempts, None
    if isinstance(source, RAJSource):
        if local_collection:
            from src.service.device_service import request_local_http_collect
            return None, None, 1, await request_local_http_collect(settings, source)
        if source.id.startswith("feed-usr-"):
            from src.news.public_feed import download_feed
            body, base, attempts = await download_feed(source.url, settings)
            return body, base, attempts, None
        body, base, attempts = await _download(client, settings, str(source.url))
        return body, base, attempts, None

    # 多个 OpenCLI 来源可能共用同一个浏览器会话。
    async with opencli_lock:
        if source.id.startswith("device-"):
            from src.service.device_service import request_local
            return await request_local(settings, source), None, 1, None
        for attempt in range(1, settings.retries + 2):
            try:
                return await _opencli(settings, source), None, attempt, None
            except Exception as exc:
                if not isinstance(exc, TimeoutError) or attempt > settings.retries:
                    raise FetchFailed(exc, attempt) from exc
                await asyncio.sleep(min(2 ** (attempt - 1), 10))


logger = logging.getLogger(__name__)


class CollectionFailure(BaseModel):
    source_id: str
    channel: Channel
    stage: Literal["fetch", "parse", "search"]
    error_type: str
    reason: str
    attempts: int
    http_status: int | None = None


class CollectionSourceResult(BaseModel):
    source_id: str
    channel: Channel
    status: Literal["success", "empty", "failed", "skipped"]
    raw_count: int | None
    valid_count: int
    skipped_count: int
    skip_reasons: dict[str, int]
    examined_count: int = 0
    duplicate_count: int = 0
    limited_count: int = 0
    raw_count_known: int = 0
    raw_unknown_count: int = 0
    unexamined_count_known: int = 0
    max_items_limited_count: int = 0
    skipped_reason: str | None = None


class CollectionResult(BaseModel):
    items: list[NewsItem] = Field(default_factory=list)
    failures: list[CollectionFailure] = Field(default_factory=list)
    empty_source_ids: list[str] = Field(default_factory=list)
    source_results: list[CollectionSourceResult] = Field(default_factory=list)
    max_items_limited_count: int = 0
    unique_url_count: int = 0


class CollectionCoordinator:
    """并发来源共享的全局采集上限与规范化 URL 去重计数。"""

    def __init__(self, max_items: int | None = None):
        self.max_items = max_items
        self.seen: set[str] = set()
        self.accepted_unique = 0
        self.limited_count = 0
        self._lock = asyncio.Lock()

    def reached(self) -> bool:
        return self.max_items is not None and self.accepted_unique >= self.max_items

    async def admit(self, items):
        accepted = []
        dropped = 0
        async with self._lock:
            for item in items:
                key = normalize_url(str(item.url))
                if key in self.seen:
                    # 不同来源/查询重复的同一 URL 保留为各自观察，但不重复占用全局名额。
                    accepted.append(item)
                elif self.max_items is None or self.accepted_unique < self.max_items:
                    self.seen.add(key)
                    self.accepted_unique += 1
                    accepted.append(item)
                else:
                    dropped += 1
                    self.limited_count += 1
        return accepted, dropped


def _channel_for(source):
    return {"newsnow": "newsnow", "RAJ": "feed", "platforms": "opencli"}[source.adapter]


class _CollectedSource(BaseModel):
    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    items: list[NewsItem]
    summary: CollectionSourceResult
    failure: CollectionFailure | None


def _failure_reason(exc):
    if isinstance(exc, (OpenCliAuthError, OpenCliError)):
        return str(exc)
    if isinstance(exc, SourceError):
        return str(exc)
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        if status == 429:
            return "HTTP 429 请求过于频繁"
        if 500 <= status <= 599:
            return f"HTTP {status} 服务端错误"
        if status in (401, 403):
            return f"HTTP {status} 需要登录或无权限"
        return f"HTTP {status} 请求失败"
    if isinstance(exc, (httpx.TimeoutException, TimeoutError)):
        return "请求或命令超时"
    if isinstance(exc, httpx.ConnectError):
        return "无法与来源建立连接"
    if isinstance(exc, httpx.TransportError):
        return "网络传输失败"
    if isinstance(exc, (json.JSONDecodeError, UnicodeDecodeError)):
        return "返回内容无法解析为 JSON"
    if isinstance(exc, FileNotFoundError):
        return "找不到 OpenCLI 命令"
    if isinstance(exc, PermissionError):
        return "OpenCLI 命令权限不足"
    if isinstance(exc, ValueError):
        return str(exc)
    return type(exc).__name__


failure_reason = _failure_reason


async def _collect_source(client, settings, source, opencli_lock, on_error=None, *,
                          coordinator=None, emit=None, local_collection=False) -> _CollectedSource:
    started = perf_counter()
    attempts = 1
    stage = "fetch"
    channel = {"newsnow": "newsnow", "RAJ": "feed", "platforms": "opencli"}[source.adapter]
    stats = ParseStats()
    items = []
    failure = None
    max_items_limited = 0
    try:
        body, base_url, attempts, local_items = await fetch_source(
            client, settings, source, opencli_lock, local_collection=local_collection)
        stage = "parse"
        if local_items is not None:
            items = _news_from_local_items(source, local_items)
            stats.raw_count = len(items)
            stats.examined_count = len(items)
        else:
            items = parse_source(source, body, base_url, stats=stats)
    except DevicePending:
        raise
    except Exception as exc:
        if isinstance(exc, FetchFailed):
            attempts = exc.attempts
            error = exc.error
        else:
            error = exc
        reason = _failure_reason(error)
        target = (redact(str(source.url)) if isinstance(source, RAJSource)
                  else f"newsnow:{source.id}" if isinstance(source, NewsNowSource)
                  else f"opencli:{source.site} {source.command}")
        elapsed = round((perf_counter() - started) * 1000, 3)
        context = {"component": "collector", "source_id": source.id, "channel": channel,
                   "attempts": attempts}
        # 本地设备已完整记录根因；服务端仅保留来源失败摘要，避免同一异常重复刷屏。
        remote_failure = type(error).__name__ in (
            "LocalCollectionFailed", "LocalCollectionUnavailable",
            "LocalFetchFailed", "LocalFetchUnavailable")
        if remote_failure or not log_exception_once(
            logger, "source_failed", error, level=logging.WARNING, stage=stage,
            request_target=target, duration_ms=elapsed,
            retry_count=max(0, attempts - 1), context=context,
        ):
            log_event(logger, logging.WARNING, "source_failed", source_id=source.id,
                      stage=stage, attempts=attempts, error_type=type(error).__name__,
                      request_target=target, duration_ms=elapsed, context=context)
        failure = CollectionFailure(
            source_id=source.id, channel=channel, stage=stage, attempts=attempts,
            error_type=type(error).__name__, reason=reason,
            http_status=error.response.status_code if isinstance(error, httpx.HTTPStatusError) else None,
        )

    if failure is None and coordinator is not None:
        items, max_items_limited = await coordinator.admit(items)
        if emit is not None and items:
            await emit(items)

    if failure is not None:
        status = "failed"
    elif not items:
        if max_items_limited:
            status = "skipped"
            log_event(logger, logging.DEBUG, "source_limited", source_id=source.id)
        else:
            status = "empty"
            log_event(logger, logging.DEBUG, "source_empty", source_id=source.id)
    else:
        status = "success"

    summary = CollectionSourceResult(
        source_id=source.id, channel=channel, status=status, raw_count=stats.raw_count,
        valid_count=len(items), skipped_count=stats.skipped_count, skip_reasons=dict(stats.skip_reasons),
        examined_count=stats.examined_count,
        raw_count_known=stats.raw_count or 0,
        raw_unknown_count=int(stats.raw_count is None),
        unexamined_count_known=max(0, (stats.raw_count or 0) - stats.examined_count),
        max_items_limited_count=max_items_limited,
        skipped_reason="max_items" if status == "skipped" else None,
    )
    if on_error:
        for position, reasons in stats.issues:
            await on_error(ProcessingError(stage="parse", source_id=source.id,
                item_positions=[position], error_type="InvalidItem",
                reason="、".join(reasons), key=f"item:{position}"))
        if failure:
            await on_error(ProcessingError(stage=failure.stage, source_id=source.id,
                error_type=failure.error_type, reason=failure.reason,
                attempts=failure.attempts, http_status=failure.http_status, key="source"))
    return _CollectedSource(items=items, summary=summary, failure=failure)


async def _collect_search_source(client, settings, source, lock, queries, on_error, *,
                                 coordinator=None, emit=None, local_collection=False):
    if not queries:
        summary = CollectionSourceResult(source_id=source.id, channel="opencli", status="failed",
            raw_count=None, valid_count=0, skipped_count=0, skip_reasons={}, raw_unknown_count=1)
        failure = CollectionFailure(
            source_id=source.id, channel="opencli", stage="search",
            error_type="SearchPlanFailed", reason="搜索条件生成失败", attempts=0)
        if on_error:
            await on_error(ProcessingError(stage="search", source_id=source.id,
                error_type="SearchPlanFailed", reason="搜索条件生成失败", key="search_plan"))
        return _CollectedSource(items=[], summary=summary, failure=failure)
    stage = current_stage.get()
    saved = stage.search.get(source.id, {}) if stage else {}
    results = [_CollectedSource.model_validate(row) for row in saved.get("pages", [])]
    items = []
    seen = {tuple(pair) for pair in saved.get("seen", [])}
    duplicates, limited, capped, previous = (saved.get(k, 0) for k in ("duplicates", "limited", "capped", "count"))
    for number, query in enumerate(queries):
        if number < len(results):
            continue
        if coordinator is not None and coordinator.reached():
            break
        async def report(error):
            if on_error:
                await on_error(error.model_copy(update={"key": f"query:{number}:{error.key}"}))
        result = await _collect_source(client, settings,
            source.model_copy(update={"query": query}), lock, report,
            local_collection=local_collection)
        results.append(result)
        candidates = []
        for item in result.items:
            key = (normalize_url(str(item.url)), item.title)
            if key in seen:
                duplicates += 1
            else:
                seen.add(key)
                if previous + len(items) + len(candidates) < source.limit:
                    candidates.append(item)
                else:
                    limited += 1
        added = []
        if candidates and coordinator is not None:
            added, dropped = await coordinator.admit(candidates)
            capped += dropped
        elif candidates:
            added = candidates
        items.extend(added)
        if added and emit is not None:
            await emit(added)
        if stage:
            stage.search[source.id] = dict(
                pages=[dict(r.model_dump(mode="json", exclude={"items"}), items=[]) for r in results],
                seen=list(seen), duplicates=duplicates, limited=limited, capped=capped, count=previous + len(items))
        if previous + len(items) >= source.limit or (coordinator is not None and coordinator.reached()):
            break
    if stage:
        stage.search.pop(source.id, None)
    reasons = Counter()
    for result in results:
        reasons.update(result.summary.skip_reasons)
    failures = [r.failure for r in results if r.failure]
    raw = [r.summary.raw_count for r in results]
    status = "success" if previous or items else "failed" if failures else "skipped" if (
        capped or (coordinator is not None and coordinator.reached())) else "empty"
    summary = CollectionSourceResult(source_id=source.id, channel="opencli",
        status=status,
        raw_count=None if any(n is None for n in raw) else sum(raw),
        valid_count=previous + len(items), skipped_count=sum(r.summary.skipped_count for r in results),
        examined_count=sum(r.summary.examined_count for r in results),
        duplicate_count=duplicates, limited_count=limited, skip_reasons=dict(reasons),
        raw_count_known=sum(r.summary.raw_count_known for r in results),
        raw_unknown_count=sum(r.summary.raw_unknown_count for r in results),
        unexamined_count_known=sum(r.summary.unexamined_count_known for r in results),
        max_items_limited_count=capped,
        skipped_reason="max_items" if status == "skipped" else None)
    return _CollectedSource(items=items, summary=summary, failure=failures[0] if failures else None)


async def collect_result(settings: CrawlSettings | None = None, *, transport=None, on_error=None,
                         search_queries=None, on_source=None, on_items=None,
                         max_items: int | None = None, local_collection=False) -> CollectionResult:
    """返回本轮可用资讯、最终失败及无可用条目的来源。"""
    settings = settings or CrawlSettings.load()
    sources = [source for source in settings.iter_sources() if source.enabled]
    coordinator = CollectionCoordinator(max_items)
    stage = current_stage.get()
    saved = stage.state.get("collection", {}) if stage else {}
    coordinator.seen.update(saved.get("seen", []))
    coordinator.accepted_unique = len(coordinator.seen)
    coordinator.limited_count = saved.get("limited", 0)
    completed = saved.get("completed", {})
    feeds = []
    other_sources = []
    for index, source in enumerate(sources):
        if source.id in completed:
            continue
        group = feeds if isinstance(source, RAJSource) else other_sources
        group.append((index, source))
    results = {index: _CollectedSource.model_validate(completed[source.id])
               for index, source in enumerate(sources) if source.id in completed}
    opencli_lock = asyncio.Lock()
    # 分阶段个人采集只下发设备请求，无需为每次唤醒初始化一个 TLS 客户端。
    client_context = nullcontext(None) if stage else httpx.AsyncClient(
        timeout=settings.timeout, headers={"User-Agent": settings.user_agent},
        follow_redirects=True, transport=transport,
    )
    async with client_context as client:
        async def collect_sources(pending):
            # 每次领取一个来源。领取时没有 await，多个协程不会取到同一条。
            for position, (index, source) in enumerate(pending):
                if coordinator.reached():
                    return
                if not stage and position > 0 and settings.interval:
                    await asyncio.sleep(settings.interval)
                if coordinator.reached():
                    return
                queries = search_queries

                async def emit(items, _index=index, _source=source):
                    if on_items is not None and items:
                        await on_items(_index, _source, items)

                try:
                    if queries is not None and source.id in queries:
                        results[index] = await _collect_search_source(
                            client, settings, source, opencli_lock, queries[source.id], on_error,
                            coordinator=coordinator, emit=emit, local_collection=local_collection)
                    else:
                        results[index] = await _collect_source(client, settings, source, opencli_lock, on_error,
                                                              coordinator=coordinator, emit=emit,
                                                              local_collection=local_collection)
                except DevicePending:
                    # 一个未回传来源占一个设备并发名额，其他来源继续消费。
                    return
                if on_source is not None:
                    await on_source(index, source, results[index].items)

        async with asyncio.TaskGroup() as tasks:
            for group, limit in (
                (feeds, settings.RAJ.concurrency),
                (other_sources, settings.concurrency),
            ):
                pending = iter(group)
                if stage:
                    limit = min(limit or settings.concurrency, settings.concurrency)
                for _ in range(min(limit or len(group), len(group))):
                    tasks.create_task(collect_sources(pending))

    missing_due_to_limit = []
    for index, source in enumerate(sources):
        if index not in results:
            if stage and not coordinator.reached():
                continue
            summary = CollectionSourceResult(
                source_id=source.id, channel=_channel_for(source), status="skipped",
                raw_count=None, valid_count=0, skipped_count=0, skip_reasons={},
                raw_unknown_count=1, skipped_reason="max_items")
            results[index] = _CollectedSource(items=[], summary=summary, failure=None)
            missing_due_to_limit.append((index, source))
    for index, source in missing_due_to_limit:
        if on_source is not None:
            await on_source(index, source, [])

    if stage:
        stage.collection = dict(
            completed={sources[i].id: dict(row.model_dump(mode="json", exclude={"items"}), items=[])
                       for i, row in results.items()},
            seen=list(coordinator.seen), limited=coordinator.limited_count)
    batch = CollectionResult(max_items_limited_count=coordinator.limited_count,
                             unique_url_count=coordinator.accepted_unique)
    for index in sorted(results):
        result = results[index]
        batch.items.extend(result.items)
        batch.source_results.append(result.summary)
        if result.failure is not None:
            batch.failures.append(result.failure)
        elif result.summary.status == "empty":
            batch.empty_source_ids.append(result.summary.source_id)
    return batch


async def collect(settings: CrawlSettings | None = None, *, transport=None) -> list[NewsItem]:
    return (await collect_result(settings, transport=transport)).items


async def collect_json(settings: CrawlSettings | None = None, *, transport=None) -> str:
    items = await collect(settings, transport=transport)
    return json.dumps([item.model_dump(mode="json") for item in items], ensure_ascii=False, indent=2) + "\n"
