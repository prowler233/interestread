"""解析。把 NewsNow、Feed 和 OpenCLI 响应转换成统一的 NewsItem。

校验字段，并记录无效条目的位置和原因，供采集阶段上报。"""
import json
import logging
from src.telemetry.tracing import log_event
from collections import Counter
from datetime import UTC, datetime

import feedparser
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from config.crawl_settings import NewsNowSource, PlatformSource, RAJSource, Source
from src.news.models import Channel, NewsItem
from src.sources.mapping import (
    OPENCLI_MAPPINGS, newsnow_fields, opencli_fields, to_news_item,
    _xml_feed_fields, _json_feed_fields,
)


from src.sources.errors import (SourceFormatError, OpenCliAuthError,
    OpenCliCommandUnavailable, NoValidItemsError, opencli_auth_failure)

logger = logging.getLogger(__name__)


class ParseStats(BaseModel):
    """原始条数包含超出采集上限的条目，跳过数只统计已检查的无效条目。"""

    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    raw_count: int | None = None
    examined_count: int = 0
    issues: list[tuple[int, tuple[str, ...]]] = Field(default_factory=list)
    skipped_count: int = 0
    skip_reasons: Counter[str] = Field(default_factory=Counter)

    def reject(self, *reasons: str, position: int = 0) -> None:
        self.issues.append((position, reasons))
        self.skipped_count += 1
        self.skip_reasons.update(reasons)


def _normalize(
    source: Source, channel: Channel, entries, read_fields, *,
    base_url: str | None = None, stats: ParseStats | None = None,
) -> list[NewsItem]:
    stats = stats if stats is not None else ParseStats()
    stats.raw_count = len(entries)
    observed_at = datetime.now(UTC)
    items = []
    for position, entry in enumerate(entries, 1):
        stats.examined_count += 1
        if not isinstance(entry, dict):
            stats.reject("invalid_entry", position=position)
            log_event(logger, logging.WARNING, "invalid_item_type", source_id=source.id, position=position)
            continue
        try:
            row = read_fields(entry, position)
        except (ValueError, TypeError, AttributeError, AssertionError) as exc:
            stats.reject("invalid_fields", position=position)
            log_event(logger, logging.WARNING, "item_read_failed", source_id=source.id, position=position,
                      error_type=type(exc).__name__)
            continue

        try:
            item = to_news_item(row, channel=channel, source_id=source.id, position=position,
                                observed_at=observed_at, base_url=base_url)
        except ValidationError as exc:
            fields = [str(error["loc"][0]) for error in exc.errors(include_input=False)]
            stats.reject(*(f"invalid_{field}" for field in fields), position=position)
            log_event(logger, logging.WARNING, "invalid_item_fields", source_id=source.id, position=position,
                      fields=list(fields))
            continue

        invalid = [field for field in ("source_excerpt", "content", "author")
                   if row.get(field) is not None and not isinstance(row[field], str)]
        if row.get("rank") not in (None, "") and item.rank is None:
            invalid.append("rank")
        if row.get("published_at") not in (None, "") and item.published_at is None:
            invalid.append("published_at")
        if invalid:
            log_event(logger, logging.WARNING, "invalid_optional_fields", source_id=source.id, position=position,
                      fields=list(invalid))
        items.append(item)
        if len(items) >= source.limit:
            break
    return items


def parse_newsnow(source: Source, payload, *, stats: ParseStats | None = None) -> list[NewsItem]:
    if (not isinstance(payload, dict) or payload.get("status") not in ("success", "cache")
            or not isinstance(payload.get("items"), list)):
        raise SourceFormatError("NewsNow 缺少有效的状态或条目列表")

    return _normalize(source, "newsnow", payload["items"], newsnow_fields, stats=stats)


def parse_feed(source: Source, payload: bytes, base_url: str, *, stats: ParseStats | None = None) -> list[NewsItem]:
    if payload.decode("utf-8-sig", errors="replace").lstrip().startswith("{"):
        feed = json.loads(payload)
        if (not isinstance(feed, dict)
                or feed.get("version") not in ("https://jsonfeed.org/version/1", "https://jsonfeed.org/version/1.1")
                or not isinstance(feed.get("items"), list)):
            raise SourceFormatError("JSON Feed 缺少有效的版本或条目列表")
        return _normalize(source, "feed", feed["items"], _json_feed_fields, base_url=base_url, stats=stats)

    feed = feedparser.parse(payload)
    if not feed.get("version") or (feed.get("bozo") and not feed.entries):
        raise SourceFormatError("无法解析 RSS 或 Atom 订阅")
    if feed.get("bozo"):
        log_event(logger, logging.WARNING, "feed_format_warning", source_id=source.id)
    return _normalize(source, "feed", feed.entries, _xml_feed_fields, base_url=base_url, stats=stats)


def parse_opencli(source: PlatformSource, payload, *, stats: ParseStats | None = None) -> list[NewsItem]:
    if (not isinstance(payload, dict) or payload.get("ok") is not True
            or not isinstance(payload.get("data"), list)):
        detail = ""
        if isinstance(payload, dict):
            try:
                detail = json.dumps(payload, ensure_ascii=False).casefold()
            except (TypeError, ValueError):
                detail = ""
        if opencli_auth_failure(detail):
            raise OpenCliAuthError("OpenCLI 未登录或登录已失效")
        raise SourceFormatError("OpenCLI 未返回成功状态和条目列表")

    if not source.fields and source.site not in OPENCLI_MAPPINGS:
        raise OpenCliCommandUnavailable(f"OpenCLI 平台 {source.site} 尚未配置字段映射")

    return _normalize(source, "opencli", payload["data"],
                      lambda entry, position: opencli_fields(source, entry, position), stats=stats)


def parse_source(source: Source, body: bytes, base_url: str | None, *, stats: ParseStats) -> list[NewsItem]:
    """按照来源配置指定的数据格式，解析已获取的响应内容。"""
    if isinstance(source, NewsNowSource):
        items = parse_newsnow(source, json.loads(body), stats=stats)
    elif isinstance(source, RAJSource):
        items = parse_feed(source, body, base_url or str(source.url), stats=stats)
    else:
        items = parse_opencli(source, json.loads(body), stats=stats)
    if stats.raw_count and not items:
        raise NoValidItemsError(f"来源返回的 {stats.raw_count} 条资讯均未通过校验")
    return items
