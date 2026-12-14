"""采集。按配置并发读取各来源，将原始响应交给解析器。

一个来源处理完成就交付有效资讯，并分别上报取数失败和解析失败。"""
import asyncio
import json
import logging
from src.tracing import log_event
from typing import Literal

import httpx
from pydantic import BaseModel, ConfigDict, Field

from config.crawl_settings import CrawlSettings, NewsNowSource, RAJSource
from src.db.failures import ProcessingError
from src.news.parse import Channel, NewsItem, ParseStats, SourceError, parse_source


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
        stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        async with asyncio.timeout(settings.platforms.timeout):
            output = bytearray()
            while chunk := await process.stdout.read(65536):
                output.extend(chunk)
                if len(output) > settings.max_response_bytes:
                    raise SourceError("OpenCLI 输出超过大小限制")
            exit_code = await process.wait()
            if exit_code != 0:
                raise SourceError(f"OpenCLI 退出码 {exit_code}")
            return bytes(output)
    finally:
        if process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.communicate()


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


async def fetch_source(client, settings, source, opencli_lock) -> tuple[bytes, str | None, int]:
    """返回来源响应正文、可获取时的实际响应地址，以及请求尝试次数。"""
    if isinstance(source, NewsNowSource):
        return await _download(client, settings, str(settings.newsnow.api_url),
                               params={"id": source.id}, headers=settings.newsnow.headers)
    if isinstance(source, RAJSource):
        if source.id.startswith("feed-usr-"):
            from src.news.public_feed import download_feed
            return await download_feed(source.url, settings)
        return await _download(client, settings, str(source.url))

    # 多个 OpenCLI 来源可能共用同一个浏览器会话。
    async with opencli_lock:
        if source.id.startswith("device-"):
            from src.service.device_service import request_local
            return await request_local(settings, source), None, 1
        for attempt in range(1, settings.retries + 2):
            try:
                return await _opencli(settings, source), None, attempt
            except Exception as exc:
                if not isinstance(exc, TimeoutError) or attempt > settings.retries:
                    raise FetchFailed(exc, attempt) from exc
                await asyncio.sleep(min(2 ** (attempt - 1), 10))


logger = logging.getLogger(__name__)


class CollectionFailure(BaseModel):
    source_id: str
    channel: Channel
    stage: Literal["fetch", "parse"]
    error_type: str
    reason: str
    attempts: int
    http_status: int | None = None


class CollectionSourceResult(BaseModel):
    source_id: str
    channel: Channel
    status: Literal["success", "empty", "failed"]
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


class CollectionResult(BaseModel):
    items: list[NewsItem] = Field(default_factory=list)
    failures: list[CollectionFailure] = Field(default_factory=list)
    empty_source_ids: list[str] = Field(default_factory=list)
    source_results: list[CollectionSourceResult] = Field(default_factory=list)


class _CollectedSource(BaseModel):
    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    items: list[NewsItem]
    summary: CollectionSourceResult
    failure: CollectionFailure | None


def _failure_reason(exc):
    if isinstance(exc, SourceError):
        return str(exc)
    if isinstance(exc, httpx.HTTPStatusError):
        return f"HTTP {exc.response.status_code}"
    if isinstance(exc, (httpx.TimeoutException, TimeoutError)):
        return "请求或命令超时"
    if isinstance(exc, httpx.ConnectError):
        return "无法与来源建立连接"
    if isinstance(exc, (json.JSONDecodeError, UnicodeDecodeError)):
        return "返回内容无法解析为 JSON"
    if isinstance(exc, FileNotFoundError):
        return "找不到 OpenCLI 命令"
    return type(exc).__name__


async def _collect_source(client, settings, source, opencli_lock, on_error=None) -> _CollectedSource:
    attempts = 1
    stage = "fetch"
    channel = {"newsnow": "newsnow", "RAJ": "feed", "platforms": "opencli"}[source.adapter]
    stats = ParseStats()
    items = []
    failure = None
    try:
        body, base_url, attempts = await fetch_source(client, settings, source, opencli_lock)
        stage = "parse"
        items = parse_source(source, body, base_url, stats=stats)
    except Exception as exc:
        if isinstance(exc, FetchFailed):
            attempts = exc.attempts
            error = exc.error
        else:
            error = exc
        reason = _failure_reason(error)
        log_event(logger, logging.WARNING, "source_failed", source_id=source.id, stage=stage,
                  attempts=attempts, error_type=type(error).__name__)
        failure = CollectionFailure(
            source_id=source.id, channel=channel, stage=stage, attempts=attempts,
            error_type=type(error).__name__, reason=reason,
            http_status=error.response.status_code if isinstance(error, httpx.HTTPStatusError) else None,
        )

    if failure is not None:
        status = "failed"
    elif not items:
        status = "empty"
        log_event(logger, logging.WARNING, "source_empty", source_id=source.id)
    else:
        status = "success"

    summary = CollectionSourceResult(
        source_id=source.id, channel=channel, status=status, raw_count=stats.raw_count,
        valid_count=len(items), skipped_count=stats.skipped_count, skip_reasons=dict(stats.skip_reasons),
        examined_count=stats.examined_count,
        raw_count_known=stats.raw_count or 0,
        raw_unknown_count=int(stats.raw_count is None),
        unexamined_count_known=max(0, (stats.raw_count or 0) - stats.examined_count),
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


async def _collect_search_source(client, settings, source, lock, queries, on_error):
    if not queries:
        summary = CollectionSourceResult(source_id=source.id, channel="opencli", status="failed",
            raw_count=None, valid_count=0, skipped_count=0, skip_reasons={}, raw_unknown_count=1)
        return _CollectedSource(items=[], summary=summary, failure=CollectionFailure(
            source_id=source.id, channel="opencli", stage="fetch",
            error_type="SearchPlanFailed", reason="搜索条件生成失败", attempts=0))
    results = []
    items = []
    seen = set()
    duplicates = limited = 0
    for number, query in enumerate(queries):
        async def report(error):
            if on_error:
                await on_error(error.model_copy(update={"key": f"query:{number}:{error.key}"}))
        result = await _collect_source(client, settings,
            source.model_copy(update={"query": query}), lock, report)
        results.append(result)
        for item in result.items:
            key = (str(item.url), item.title)
            if key in seen:
                duplicates += 1
            else:
                seen.add(key)
                if len(items) < source.limit:
                    items.append(item)
                else:
                    limited += 1
        if len(items) >= source.limit:
            break
    from collections import Counter
    reasons = Counter()
    for result in results:
        reasons.update(result.summary.skip_reasons)
    failures = [r.failure for r in results if r.failure]
    raw = [r.summary.raw_count for r in results]
    summary = CollectionSourceResult(source_id=source.id, channel="opencli",
        status="success" if items else "failed" if failures else "empty",
        raw_count=None if any(n is None for n in raw) else sum(raw),
        valid_count=len(items), skipped_count=sum(r.summary.skipped_count for r in results),
        examined_count=sum(r.summary.examined_count for r in results),
        duplicate_count=duplicates, limited_count=limited, skip_reasons=dict(reasons),
        raw_count_known=sum(r.summary.raw_count_known for r in results),
        raw_unknown_count=sum(r.summary.raw_unknown_count for r in results),
        unexamined_count_known=sum(r.summary.unexamined_count_known for r in results))
    return _CollectedSource(items=items, summary=summary, failure=failures[0] if failures else None)


async def collect_result(settings: CrawlSettings | None = None, *, transport=None, on_error=None, search_queries=None, on_source=None) -> CollectionResult:
    """返回本轮可用资讯、最终失败及无可用条目的来源。"""
    settings = settings or CrawlSettings.load()
    sources = [source for source in settings.iter_sources() if source.enabled]
    feeds = []
    other_sources = []
    for index, source in enumerate(sources):
        group = feeds if isinstance(source, RAJSource) else other_sources
        group.append((index, source))
    results: dict[int, _CollectedSource] = {}
    opencli_lock = asyncio.Lock()
    async with httpx.AsyncClient(
        timeout=settings.timeout, headers={"User-Agent": settings.user_agent},
        follow_redirects=True, transport=transport,
    ) as client:
        async def collect_sources(pending):
            # 每次领取一个来源。领取时没有 await，多个协程不会取到同一条。
            for position, (index, source) in enumerate(pending):
                if position > 0 and settings.interval:
                    await asyncio.sleep(settings.interval)
                queries = search_queries
                if queries is not None and source.id in queries:
                    results[index] = await _collect_search_source(
                        client, settings, source, opencli_lock, queries[source.id], on_error)
                else:
                    results[index] = await _collect_source(client, settings, source, opencli_lock, on_error)
                if on_source is not None:
                    await on_source(index, source, results[index].items)

        async with asyncio.TaskGroup() as tasks:
            for group, limit in (
                (feeds, settings.RAJ.concurrency),
                (other_sources, settings.concurrency),
            ):
                pending = iter(group)
                for _ in range(min(limit or len(group), len(group))):
                    tasks.create_task(collect_sources(pending))

    batch = CollectionResult()
    for index in range(len(sources)):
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
