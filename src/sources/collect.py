"""采集。按配置并发把来源下发给当前用户的本机 Local Worker，并汇总回传结果。

一个来源处理完成就交付有效资讯，并分别上报取数失败和解析失败。"""
import asyncio
import json
import logging
from collections import Counter
from datetime import datetime
from src.telemetry.tracing import annotate_span, log_event, log_exception_once, redact
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, computed_field, model_validator

from config.crawl_settings import CrawlSettings, NewsNowSource, RAJSource, PlatformSource
from src.tasks.failures import ProcessingError
from src.contracts.errors import ErrorCode, ErrorInfo, classify_failure, error_info
from src.workflow.stage import current_stage, DevicePending
from src.news.models import Channel, NewsItem
from src.sources.errors import NoValidItemsError, OpenCliAuthError, OpenCliError, SourceError
from src.sources.parse import ParseStats, parse_source
from src.news.identity import normalize_url
from src.sources.mapping import _published_at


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


async def fetch_source(settings, source, *, cursor=None) -> tuple[bytes | None, str | None, int, list | None]:
    """所有来源都下发给当前用户的本机 Local Worker，服务器不再直连来源。"""
    if isinstance(source, (NewsNowSource, RAJSource)):
        from src.devices.service import request_local_http_collect
        return None, None, 1, await request_local_http_collect(settings, source)
    if isinstance(source, PlatformSource) and source.id.startswith("device-"):
        from src.devices.service import request_local
        return await request_local(settings, source, cursor=cursor), None, 1, None
    raise SourceError("来源只能通过本机 Local Worker 采集")


logger = logging.getLogger(__name__)


class CollectionFailure(BaseModel):
    source_id: str
    channel: Channel
    stage: Literal["fetch", "parse", "search"]
    error_type: str = Field(default="", exclude=True)
    reason: str = Field(default="", exclude=True)
    attempts: int
    http_status: int | None = Field(default=None, exclude=True)
    trace_id: str | None = None
    stop_source: bool = False
    error_code: ErrorCode | None = None

    @computed_field
    @property
    def error(self) -> ErrorInfo:
        return error_info(self.error_code)

    @model_validator(mode="after")
    def business_state(self):
        if self.error_code is None:
            self.error_code = classify_failure(self.error_type, self.stage, self.http_status)
        self.stop_source = self.stop_source or self.error_type in (
            "OpenCliAuthError", "OpenCliCommandUnavailable", "OpenCliConnectionUnavailable")
        self.stop_source = self.stop_source or self.error_code in (
            ErrorCode.SOURCE_GONE, ErrorCode.SOURCE_ACCESS, ErrorCode.SOURCE_FORMAT,
            ErrorCode.SOURCE_RATE_LIMIT, ErrorCode.PLATFORM_LOGIN, ErrorCode.DEVICE_OFFLINE,
            ErrorCode.COMMAND_UNAVAILABLE)
        from opentelemetry import trace
        context = trace.get_current_span().get_span_context()
        if self.trace_id is None and context.is_valid:
            self.trace_id = trace.format_trace_id(context.trace_id)
        return self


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
    balance_limited_count: int = 0
    stop_reason: str | None = None


class CollectionCoordinator:
    """并发来源共享的采集配额：目标、单来源/分类公平配额。

    未提供任何公平参数时保持原有行为：只按目标条数和规范化 URL 去重。
    开启公平配额后，每个来源、每个分类都有上限；达到上限只丢弃超出部分，
    不等待也不回滚已经通过的条目。所有状态都可由 collect_result 持久化到检查点。
    """

    def __init__(self, max_items: int | None = None, qualifies=None, *,
                 outcome_of=None, source_limit: int | None = None,
                 source_scan_limit: int | None = None,
                 source_scan_limits: dict[str, int] | None = None,
                 tag_limit: int | None = None, tag_limits: dict[str, int] | None = None,
                 final_filter=False):
        self.final_filter = final_filter
        self.tags_by_url = {}
        self.max_items = max_items
        self.qualifies = qualifies
        self.outcome_of = outcome_of
        self.filtering = final_filter or qualifies is not None or outcome_of is not None
        self.source_limit = source_limit
        self.source_scan_limit = source_scan_limit
        self.source_scan_limits = source_scan_limits
        self.tag_limit = tag_limit
        self.tag_limits = tag_limits
        self.fair = any(value is not None for value in (
            outcome_of, source_limit, source_scan_limit, source_scan_limits, tag_limit, tag_limits))
        self.qualified: set[str] = set()
        self.seen: set[str] = set()
        self.accepted_unique = 0
        self.limited_count = 0
        self.balance_limited_count = 0
        self.source_kept: Counter = Counter()
        self.source_scanned: Counter = Counter()
        self.tag_kept: Counter = Counter()
        self.keyword_kept: Counter = Counter()
        self.stop_reason: str | None = None
        self._lock = asyncio.Lock()

    def _target_count(self) -> int:
        return len(self.qualified) if self.filtering else self.accepted_unique

    def reached(self) -> bool:
        if self.stop_reason is not None:
            return True
        if self.max_items is not None and self._target_count() >= self.max_items:
            self.stop_reason = "target_reached"
            return True
        return False

    def source_exhausted(self, source_id: str) -> bool:
        """该来源是否已达到本轮允许进入筛选的条数或收录配额。"""
        if self.source_limit is not None and self.source_kept[source_id] >= self.source_limit:
            return True
        limit = self._scan_limit_for(source_id)
        return limit is not None and self.source_scanned[source_id] >= limit

    def reset_kept(self, rows):
        """恢复时以数据库已提交的观察为准，旧初筛配额不带入新阶段。"""
        self.qualified.clear()
        self.source_kept.clear()
        self.tag_kept.clear()
        self.tags_by_url.clear()
        self.stop_reason = None
        for url, source_id, tags in rows:
            self.qualified.add(url)
            self.source_kept[source_id] += 1
            tag_set = set(tags or ())
            self.tags_by_url[url] = tag_set
            self.tag_kept.update(tag_set)

    @staticmethod
    def keyword_key(source_id: str, keyword: str) -> str:
        return f"{source_id}\x1f{keyword}"

    def _tag_allowed(self, tag: str, previous: set[str]) -> bool:
        if tag in previous:
            return True
        if self.tag_limits is not None and tag in self.tag_limits:
            return self.tag_kept[tag] < self.tag_limits[tag]
        return self.tag_limit is None or self.tag_kept[tag] < self.tag_limit

    def keep(self, url, source_id, tags, *, keyword: str | None = None,
             keyword_limit: int | None = None):
        """将最终通过关键词相关性筛选、去重的结果计入配额；满额的小标题不影响其他小标题。"""
        if not self.final_filter:
            return tags
        existing = url in self.qualified
        if not existing and (self.reached() or (
                self.source_limit is not None and self.source_kept[source_id] >= self.source_limit)):
            return []
        keyword_key = self.keyword_key(source_id, keyword) if keyword else None
        if (not existing and keyword_key is not None and keyword_limit is not None
                and self.keyword_kept[keyword_key] >= keyword_limit):
            return []
        previous = self.tags_by_url.get(url, set())
        allowed = [tag for tag in dict.fromkeys(tags) if self._tag_allowed(tag, previous)]
        if allowed:
            new_tags = set(allowed) - previous
            self.tags_by_url[url] = previous | new_tags
            self.tag_kept.update(new_tags)
            if not existing:
                self.qualified.add(url)
                self.source_kept[source_id] += 1
                if keyword_key is not None:
                    self.keyword_kept[keyword_key] += 1
        return allowed

    def tags_full(self, tags):
        if not tags:
            return False
        if self.tag_limits is not None:
            relevant = [tag for tag in tags if tag in self.tag_limits]
            if relevant and all(self.tag_kept[tag] >= self.tag_limits[tag] for tag in relevant):
                return True
        return self.tag_limit is not None and all(self.tag_kept[tag] >= self.tag_limit for tag in tags)

    def _scan_limit_for(self, source_id: str | None):
        if source_id is not None and self.source_scan_limits and source_id in self.source_scan_limits:
            return self.source_scan_limits[source_id]
        return self.source_scan_limit

    def export_state(self):
        return {
            "seen": list(self.seen), "qualified": list(self.qualified),
            "limited": self.limited_count, "balance_limited": self.balance_limited_count,
            "source_kept": dict(self.source_kept), "source_scanned": dict(self.source_scanned),
            "tag_kept": dict(self.tag_kept), "keyword_kept": dict(self.keyword_kept),
            "stop_reason": self.stop_reason,
        }

    def restore_state(self, saved):
        self.seen.update(saved.get("seen", []))
        self.qualified.update(saved.get("qualified", []))
        self.accepted_unique = len(self.seen)
        self.limited_count = saved.get("limited", 0)
        self.balance_limited_count = saved.get("balance_limited", 0)
        self.source_kept.update(saved.get("source_kept", {}))
        self.source_scanned.update(saved.get("source_scanned", {}))
        self.tag_kept.update(saved.get("tag_kept", {}))
        self.keyword_kept.update(saved.get("keyword_kept", {}))
        self.stop_reason = saved.get("stop_reason")

    async def admit(self, items, source_id: str | None = None):
        accepted = []
        dropped = 0
        async with self._lock:
            if not self.fair:
                for item in items:
                    key = normalize_url(str(item.url))
                    matches = self.qualifies(item) if self.qualifies is not None else True
                    counted = key in (self.qualified if self.qualifies is not None else self.seen)
                    if matches and not counted and self.reached():
                        dropped += 1
                        self.limited_count += 1
                        continue
                    self.seen.add(key)
                    self.accepted_unique = len(self.seen)
                    if matches:
                        self.qualified.add(key)
                    accepted.append(item)
                return accepted, dropped
            for item in items:
                key = normalize_url(str(item.url))
                if self.stop_reason is not None:
                    dropped += 1
                    continue
                new_url = key not in self.seen
                counted = key in self.qualified if self.filtering else not new_url
                outcome = self.outcome_of(item) if self.outcome_of is not None and not counted else None
                if outcome is not None:
                    matches = outcome.status == "kept"
                    tags = list(outcome.tags)
                else:
                    matches = self.qualifies(item) if self.qualifies is not None and not counted else True
                    tags = []
                if self.max_items is not None and self._target_count() >= self.max_items:
                    self.stop_reason = "target_reached"
                    dropped += 1
                    if matches and not counted:
                        self.limited_count += 1
                    continue
                if self.final_filter:
                    scan_limit = self._scan_limit_for(source_id)
                    if new_url and scan_limit is not None and self.source_scanned[source_id] >= scan_limit:
                        self.balance_limited_count += 1
                        dropped += 1
                        continue
                elif matches and not counted:
                    if (source_id is not None and self.source_limit is not None
                            and self.source_kept[source_id] >= self.source_limit):
                        self.balance_limited_count += 1
                        dropped += 1
                        continue
                    if (self.tag_limit is not None
                            and any(self.tag_kept[tag] >= self.tag_limit for tag in tags)):
                        self.balance_limited_count += 1
                        dropped += 1
                        continue
                    scan_limit_here = self._scan_limit_for(source_id)
                    if (new_url and source_id is not None and scan_limit_here is not None
                            and self.source_scanned[source_id] >= scan_limit_here):
                        self.balance_limited_count += 1
                        dropped += 1
                        continue
                    self.qualified.add(key)
                    if source_id is not None:
                        self.source_kept[source_id] += 1
                    for tag in set(tags):
                        self.tag_kept[tag] += 1
                elif (new_url and source_id is not None and self._scan_limit_for(source_id) is not None
                        and self.source_scanned[source_id] >= self._scan_limit_for(source_id)):
                    self.balance_limited_count += 1
                    dropped += 1
                    continue
                self.seen.add(key)
                self.accepted_unique = len(self.seen)
                accepted.append(item)
                if source_id is not None and new_url:
                    self.source_scanned[source_id] += 1
                if self.max_items is not None and self._target_count() >= self.max_items:
                    self.stop_reason = "target_reached"
            return accepted, dropped


def _channel_for(source):
    return {"newsnow": "newsnow", "RAJ": "feed", "platforms": "opencli"}[source.adapter]


class _CollectedSource(BaseModel):
    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    items: list[NewsItem]
    summary: CollectionSourceResult
    failure: CollectionFailure | None
    # 仅本机搜索任务回传：该 OpenCLI 命令是否有原生 page/offset/start 分页参数。
    pagination: bool | None = None


def _failure_reason(exc):
    if isinstance(exc, (OpenCliAuthError, OpenCliError)):
        return str(exc)
    if isinstance(exc, SourceError):
        return str(exc)
    if isinstance(exc, TimeoutError):
        return "请求或命令超时"
    if isinstance(exc, (json.JSONDecodeError, UnicodeDecodeError)):
        return "返回内容无法解析为 JSON"
    if isinstance(exc, FileNotFoundError):
        return "找不到 OpenCLI 命令"
    if isinstance(exc, PermissionError):
        return "OpenCLI 命令权限不足"
    if isinstance(exc, ValueError):
        return str(exc)
    return type(exc).__name__


async def _collect_source(settings, source, on_error=None, *,
                          coordinator=None, emit=None, query_tags=(),
                          cursor=None) -> _CollectedSource:
    attempts = 1
    stage = "fetch"
    channel = {"newsnow": "newsnow", "RAJ": "feed", "platforms": "opencli"}[source.adapter]
    stats = ParseStats()
    items = []
    failure = None
    max_items_limited = 0
    try:
        body, base_url, attempts, local_items = await fetch_source(settings, source, cursor=cursor)
        stage = "parse"
        if local_items is not None:
            items = _news_from_local_items(source, local_items)
            stats.raw_count = len(items)
            stats.examined_count = len(items)
        else:
            items = parse_source(source, body, base_url, stats=stats)
    except DevicePending:
        raise
    except NoValidItemsError:
        # 返回了条目但都被校验/基础筛选剔除：这是正常排除，不是来源故障。
        log_event(logger, logging.DEBUG, "source_all_items_invalid", source_id=source.id,
                  skipped_count=stats.skipped_count)
    except Exception as exc:
        error = exc
        reason = _failure_reason(error)
        target = (redact(str(source.url)) if isinstance(source, RAJSource)
                  else f"newsnow:{source.id}" if isinstance(source, NewsNowSource)
                  else f"opencli:{source.site} {source.command}")
        # 本地设备已完整记录根因；服务端仅保留来源失败摘要，避免同一异常重复刷屏。
        remote_failure = type(error).__name__ in (
            "LocalCollectionFailed", "LocalCollectionUnavailable",
            "LocalFetchFailed", "LocalFetchUnavailable")
        if remote_failure or not log_exception_once(
            logger, "source_failed", error, level=logging.WARNING, stage=stage,
            source_id=source.id, attempts=attempts, request_target=target,
        ):
            annotate_span(stage=stage, source_id=source.id, request_target=target,
                          attempts=attempts,
                          error_type=type(error).__name__, failed=True)
            log_event(logger, logging.WARNING, "source_failed", source_id=source.id,
                      stage=stage, attempts=attempts, error_type=type(error).__name__)
        failure = CollectionFailure(
            source_id=source.id, channel=channel, stage=stage, attempts=attempts,
            error_type=type(error).__name__, reason=reason,
            http_status=getattr(getattr(error, "response", None), "status_code", None),
            error_code=getattr(error, "error_code", None), stop_source=getattr(error, "stop_source", False),
        )

    if failure is None and isinstance(source, PlatformSource) and source.needs_query and (source.query or "").strip():
        # Attach provenance after parsing, never from a device-provided item.
        items = [item.model_copy(update={"search_query": source.query,
                                        "search_tags": list(query_tags)}) for item in items]
    if failure is None and coordinator is not None:
        items, max_items_limited = await coordinator.admit(items, source.id)
        if emit is not None and items:
            await emit(items)

    pagination = None
    if (failure is None and isinstance(source, PlatformSource) and source.needs_query and body):
        try:
            raw_payload = json.loads(body)
            if isinstance(raw_payload, dict) and isinstance(raw_payload.get("pagination"), bool):
                pagination = raw_payload["pagination"]
        except (ValueError, TypeError):
            pagination = None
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
        skipped_reason=("max_items" if coordinator is None or coordinator.stop_reason == "target_reached"
                        else coordinator.stop_reason or "balance_limited") if status == "skipped" else None,
    )
    if on_error:
        if failure:
            await on_error(ProcessingError(stage=failure.stage, source_id=source.id,
                error_type=failure.error_type, reason=failure.reason,
                error_code=failure.error_code,
                attempts=failure.attempts, http_status=failure.http_status, key="source"))
    return _CollectedSource(items=items, summary=summary, failure=failure, pagination=pagination)


async def _collect_search_source(settings, source, queries, on_error, *,
                                 coordinator=None, emit=None, query_tags=None,
                                 query_labels=None):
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
    accepted_urls = set(saved.get("accepted_urls", ()))
    for number, query in enumerate(queries):
        if results and results[-1].failure and results[-1].failure.stop_source:
            break
        if number < len(results):
            continue
        if coordinator is not None and (
                coordinator.reached() or coordinator.source_exhausted(source.id)):
            break
        tags = (query_tags or {}).get(query, ())
        if coordinator and coordinator.final_filter and coordinator.tags_full(
                [query_labels.get(tag, tag) for tag in tags] if query_labels else tags):
            results.append(_CollectedSource(items=[], failure=None, summary=CollectionSourceResult(
                source_id=source.id, channel="opencli", status="skipped", raw_count=0,
                valid_count=0, skipped_count=0, skip_reasons={}, skipped_reason="category_limit")))
            continue

        async def report(error):
            if on_error:
                await on_error(error.model_copy(update={"key": f"query:{number}:{error.key}"}))
        result = await _collect_source(
            settings, source.model_copy(update={"query": query}), report,
            query_tags=(query_tags or {}).get(query, ()))
        results.append(result)
        if result.failure and result.failure.stop_source:
            break
        candidates = []
        page_urls = set()
        for item in result.items:
            url = normalize_url(str(item.url))
            key = (url, item.title, query)
            if key in seen:
                duplicates += 1
            else:
                seen.add(key)
                if url in accepted_urls or url in page_urls or len(accepted_urls) + len(page_urls) < source.limit:
                    if url not in accepted_urls:
                        page_urls.add(url)
                    candidates.append(item)
                else:
                    limited += 1
        added = []
        if candidates and coordinator is not None:
            added, dropped = await coordinator.admit(candidates, source.id)
            capped += dropped
        elif candidates:
            added = candidates
        items.extend(added)
        accepted_urls.update(normalize_url(str(item.url)) for item in added)
        if added and emit is not None:
            await emit(added)
        if stage:
            stage.search[source.id] = dict(
                pages=[dict(r.model_dump(mode="json", exclude={"items"}), items=[]) for r in results],
                seen=list(seen), duplicates=duplicates, limited=limited, capped=capped, count=previous + len(items),
                accepted_urls=list(accepted_urls))
        if (len(accepted_urls) >= source.limit
                or (coordinator is not None and (
                    coordinator.reached() or coordinator.source_exhausted(source.id)))):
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
        skipped_reason=("max_items" if coordinator is None or coordinator.stop_reason == "target_reached"
                        else coordinator.stop_reason or "balance_limited") if status == "skipped" else None)
    return _CollectedSource(items=items, summary=summary, failure=failures[0] if failures else None)


def _interleave(groups):
    """按轮次交错多个来源分组：每轮每组各取一个，避免依赖配置顺序的来源霸占预算。"""
    result, round_index = [], 0
    while True:
        added = False
        for group in groups:
            if round_index < len(group):
                result.append(group[round_index])
                added = True
        if not added:
            return result
        round_index += 1


def _rotate_queries(queries, query_tags, position):
    """让不同搜索来源从不同小标题的第一条查询开始，轮转查询而不是总从第一段开始。"""
    queries = list(queries)
    if position <= 0 or len(queries) <= 1 or not query_tags:
        return queries
    buckets = []
    for query in queries:
        tags = query_tags.get(query) or ()
        key = tags[0] if tags else None
        if buckets and buckets[-1][0] == key:
            buckets[-1][1].append(query)
        else:
            buckets.append((key, [query]))
    if len(buckets) <= 1:
        return queries
    ordered = [query for _, bucket in buckets for query in bucket]
    bucket_index = position % len(buckets)
    bucket = buckets[bucket_index][1]
    first = bucket[(position // len(buckets)) % len(bucket)]
    start = ordered.index(first)
    return ordered[start:] + ordered[:start]



async def _collect_polling_source(settings, source, controller, coordinator, *,
                                  inflight_gate=None, on_error=None, emit=None):
    """小标题/关键词轮询：分页源每轮取 5 条；不支持分页的源首轮取 15 条并缓存 Redis。"""
    from src.workflow.scheduling import (
        clear_cached_keyword_results, load_cached_keyword_results, save_keyword_results,
    )
    source_id = source.id
    local_seen = controller.seen_urls(source_id)

    async def emit_items(raw_items):
        fresh = []
        for item in raw_items:
            url = normalize_url(str(item.url))
            if url in local_seen:
                continue
            local_seen.add(url)
            fresh.append(item)
        if not fresh:
            return [], 0
        accepted, dropped = await coordinator.admit(fresh, source_id)
        controller.remember_urls(source_id, [normalize_url(str(i.url)) for i in fresh])
        if accepted and emit is not None:
            await emit(accepted)
        return accepted, dropped

    stopped = False
    while not coordinator.reached() and not stopped:
        jobs = controller.plan_source(source_id, coordinator)
        if not jobs:
            break
        progressed = False
        for job in jobs:
            if coordinator.reached():
                break
            section = job["section"]
            keyword = job["keyword"]
            if controller.section_full(section, coordinator) or not controller.keyword_available(
                    source_id, section, keyword, coordinator):
                continue
            if inflight_gate is not None:
                await inflight_gate()
                if coordinator.reached():
                    break
            rounds_used = job["round"]
            section_limit = controller.limits[section.key]
            page_size = section_limit["page_size"]
            cached = None
            if controller.run_id:
                try:
                    cached = await load_cached_keyword_results(controller.run_id, source_id, keyword)
                except Exception:
                    cached = None
            if cached is not None:
                start = rounds_used * page_size
                page_raw = cached[start:start + page_size]
                if not page_raw:
                    controller.exhaust_keyword(source_id, section, keyword)
                    continue
                items = []
                for raw in page_raw:
                    try:
                        items.append(NewsItem.model_validate(raw))
                    except ValueError:
                        continue
                accepted, dropped = await emit_items(items)
                controller.commit_query(source_id, job)
                progressed = True
                controller.add_emitted(source_id, len(accepted), dropped)
                if start + page_size >= len(cached) or len(page_raw) < page_size:
                    controller.exhaust_keyword(source_id, section, keyword)
                    if controller.run_id:
                        try:
                            await clear_cached_keyword_results(controller.run_id, source_id, keyword)
                        except Exception:
                            pass
                continue
            fallback_limit = max(1, min(int(getattr(source, "max_limit", 100) or 100), 100))
            cursor = controller.page_cursor(section.key, rounds_used,
                                            fallback_limit=fallback_limit)
            query_source = source.model_copy(update={
                "query": keyword, "limit": fallback_limit})
            result = await _collect_source(
                settings, query_source, on_error, query_tags=[section.key], cursor=cursor)
            # 只有拿到回传后才推进游标/轮次；DevicePending 时保留原状态等待下阶段重放。
            controller.commit_query(source_id, job)
            progressed = True
            raw_items = list(result.items)
            # 新 Local Worker 会回传是否支持原生分页；旧版本按条数是否超过一页回退判断。
            non_paginated = (result.pagination is False or
                             (result.pagination is None and len(raw_items) > page_size))
            if non_paginated and raw_items:
                # 不支持原生分页的源在首轮一次性返回最多 m 条：全部缓存到 Redis 再按页消费。
                stored = False
                if controller.run_id:
                    try:
                        stored = await save_keyword_results(
                            controller.run_id, source_id, keyword, raw_items)
                    except Exception:
                        stored = False
                if stored:
                    accepted, dropped = await emit_items(raw_items[:page_size])
                    controller.add_result(source_id, result.summary, len(accepted), dropped)
                    if len(raw_items) <= page_size:
                        controller.exhaust_keyword(source_id, section, keyword)
                        if controller.run_id:
                            try:
                                await clear_cached_keyword_results(
                                    controller.run_id, source_id, keyword)
                            except Exception:
                                pass
                else:
                    accepted, dropped = await emit_items(raw_items)
                    controller.add_result(source_id, result.summary, len(accepted), dropped)
                    controller.exhaust_keyword(source_id, section, keyword)
            else:
                accepted, dropped = await emit_items(raw_items)
                controller.add_result(source_id, result.summary, len(accepted), dropped)
                # 不能用“本页少于 p 条”或“原始条数达到 m”来猜来源耗尽；只以真实
                # 空页/全重复页为耗尽信号。有效入库没到 m 就继续取下一页。
                if not raw_items or (raw_items and not accepted):
                    controller.exhaust_keyword(source_id, section, keyword)
            if result.failure is not None:
                controller.record_failure(source_id, result.failure)
                if result.failure.stop_source:
                    stopped = True
                    break
            if not raw_items:
                controller.exhaust_keyword(source_id, section, keyword)
        if not progressed:
            break
    stats = controller.stats(source_id)
    failures = stats.get("failures") or []
    failure = CollectionFailure.model_validate(failures[-1]) if failures else None
    status = "success" if stats["valid_count"] else ("failed" if failure is not None else "empty")
    summary = CollectionSourceResult(
        source_id=source_id, channel=_channel_for(source), status=status,
        raw_count=stats["raw_count_known"] or None, valid_count=stats["valid_count"],
        skipped_count=stats["skipped_count"], skip_reasons=dict(stats["skip_reasons"]),
        examined_count=stats["examined_count"], duplicate_count=stats["duplicate_count"],
        limited_count=stats["limited_count"], raw_count_known=stats["raw_count_known"],
        raw_unknown_count=stats["raw_unknown_count"],
        max_items_limited_count=stats["max_items_limited_count"],
    )
    return _CollectedSource(items=[], summary=summary, failure=failure)


async def collect_result(settings: CrawlSettings | None = None, *, on_error=None,
                         search_queries=None, on_source=None, on_items=None,
                         max_items: int | None = None, qualifies=None,
                         initial_qualified=(), query_tags=None, outcome_of=None,
                         source_limit: int | None = None, source_scan_limit: int | None = None,
                         source_scan_limits: dict[str, int] | None = None,
                         tag_limit: int | None = None, tag_limits: dict[str, int] | None = None,
                         coordinator=None, kept_rows=(), query_labels=None, polling=None,
                         inflight_gate=None) -> CollectionResult:
    """返回本轮可用资讯、最终失败及无可用条目的来源。"""
    settings = settings or CrawlSettings.load()
    sources = [source for source in settings.iter_sources() if source.enabled]
    coordinator = coordinator or CollectionCoordinator(
        max_items, qualifies, outcome_of=outcome_of, source_limit=source_limit,
        source_scan_limit=source_scan_limit, source_scan_limits=source_scan_limits,
        tag_limit=tag_limit, tag_limits=tag_limits)
    stage = current_stage.get()
    saved = stage.state.get("collection", {}) if stage else {}
    coordinator.restore_state(saved)
    if coordinator.final_filter:
        coordinator.reset_kept(kept_rows)
    coordinator.qualified.update(initial_qualified)
    coordinator.seen.update(initial_qualified)
    coordinator.accepted_unique = len(coordinator.seen)
    completed = saved.get("completed", {})
    feeds = []
    searchable_platform = []
    fixed_platform = []
    newsnow = []
    for index, source in enumerate(sources):
        if source.id in completed:
            continue
        if isinstance(source, RAJSource):
            group = feeds
        elif isinstance(source, PlatformSource) and source.needs_query:
            group = searchable_platform
        elif isinstance(source, PlatformSource):
            group = fixed_platform
        else:
            group = newsnow
        group.append((index, source))
    # 搜索来源、固定平台来源和热榜轮流进入采集，不让配置顺序靠前的固定来源先耗尽预算。
    other_sources = _interleave([searchable_platform, fixed_platform, newsnow])
    # 位置按完整来源列表计算并跨阶段唤醒保持稳定，已完成来源不能让其余来源的查询轮转漂移。
    query_positions = {
        index: position for position, index in enumerate(
            index for index, source in enumerate(sources)
            if search_queries is not None and source.id in search_queries)
    }
    results = {index: _CollectedSource.model_validate(completed[source.id])
               for index, source in enumerate(sources) if source.id in completed}
    async def collect_sources(pending):
        # 每次领取一个来源。领取时没有 await，多个协程不会取到同一条。
        for position, (index, source) in enumerate(pending):
            if coordinator.reached():
                return
            if inflight_gate is not None:
                await inflight_gate()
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
                if (polling is not None and getattr(polling, "enabled", False)
                        and isinstance(source, PlatformSource) and source.needs_query
                        and queries is not None and source.id in queries):
                    results[index] = await _collect_polling_source(
                        settings, source, polling, coordinator,
                        inflight_gate=inflight_gate, on_error=on_error, emit=emit)
                elif queries is not None and source.id in queries:
                    source_queries = _rotate_queries(
                        queries[source.id], query_tags, query_positions.get(index, 0))
                    results[index] = await _collect_search_source(
                        settings, source, source_queries, on_error,
                        coordinator=coordinator, emit=emit,
                        query_tags=query_tags, query_labels=query_labels)
                else:
                    results[index] = await _collect_source(
                        settings, source, on_error, coordinator=coordinator, emit=emit,
                        query_tags=(query_tags or {}).get(getattr(source, "query", None), ()))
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
                raw_unknown_count=1,
                skipped_reason=("max_items" if coordinator.stop_reason == "target_reached"
                                else coordinator.stop_reason or "max_items"))
            results[index] = _CollectedSource(items=[], summary=summary, failure=None)
            missing_due_to_limit.append((index, source))
    for index, source in missing_due_to_limit:
        if on_source is not None:
            await on_source(index, source, [])

    if stage:
        stage.collection = dict(
            completed={sources[i].id: dict(row.model_dump(mode="json", exclude={"items"}), items=[])
                       for i, row in results.items()},
            **coordinator.export_state())
    batch = CollectionResult(max_items_limited_count=coordinator.limited_count,
                             unique_url_count=coordinator.accepted_unique,
                             balance_limited_count=coordinator.balance_limited_count,
                             stop_reason=coordinator.stop_reason)
    for index in sorted(results):
        result = results[index]
        batch.items.extend(result.items)
        batch.source_results.append(result.summary)
        if result.failure is not None:
            batch.failures.append(result.failure)
        elif result.summary.status == "empty":
            batch.empty_source_ids.append(result.summary.source_id)
    return batch
