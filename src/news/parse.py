"""解析。把 NewsNow、Feed 和 OpenCLI 响应转换成统一的 NewsItem。

校验字段，并记录无效条目的位置和原因，供采集阶段上报。"""
import calendar
import json
import logging
import re
from src.tracing import log_event
from collections import Counter
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from typing import Literal
from urllib.parse import quote, unquote_plus, urljoin, urlsplit, urlunsplit

import feedparser
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, HttpUrl, ValidationError, model_validator

from config.crawl_settings import NewsNowSource, PlatformSource, RAJSource, Source


class SourceError(ValueError):
    """适合直接显示的来源错误原因。"""


class OpenCliError(SourceError):
    """OpenCLI 命令执行失败。"""


class OpenCliAuthError(OpenCliError):
    """OpenCLI 未登录或登录态失效。"""


class OpenCliCommandUnavailable(OpenCliError):
    """当前命令或输出格式不可用，继续换关键词也无法运行。"""


def opencli_auth_failure(detail):
    return bool(re.search(
        r"(?i)(not logged|未登录|请先登录|login required|sign in|unauthori[sz]ed|"
        r"\b401\b|auth.*(?:fail|expire)|登录.*(?:失效|过期))", detail))


logger = logging.getLogger(__name__)
Channel = Literal["newsnow", "feed", "opencli", "web"]

# 只移除明确用于点击归因的参数；文章 ID 等业务查询参数保留。
TRACKING_PARAMS = frozenset({
    "fbclid", "gclid", "dclid", "gbraid", "wbraid", "msclkid", "yclid",
    "mc_cid", "mc_eid", "igshid", "mkt_tok", "spm", "scm", "scid",
    "share_token", "_hsenc", "_hsmi", "vero_id", "oly_enc_id", "oly_anon_id",
})


def normalize_url(value) -> str:
    """统一 URL 规范化：仅做保守清理，保留路径大小写和业务查询参数。"""
    if hasattr(value, "geturl"):
        value = value.geturl()
    raw = str(value).strip()
    try:
        parts = urlsplit(raw)
    except ValueError:
        return raw.split("#", 1)[0]
    scheme = parts.scheme.lower()
    if not scheme or not parts.netloc:
        return raw.split("#", 1)[0]
    host = (parts.hostname or "").rstrip(".").lower()
    if not host:
        return raw.split("#", 1)[0]
    host = f"[{host}]" if ":" in host else host
    try:
        port = parts.port
    except ValueError:
        port = None
    if port is not None and not ((scheme == "http" and port == 80) or (scheme == "https" and port == 443)):
        host = f"{host}:{port}"
    if parts.username is not None:
        userinfo = parts.username + (f":{parts.password}" if parts.password is not None else "")
        host = userinfo + "@" + host
    path = parts.path or "/"
    kept = []
    for segment in parts.query.split("&"):
        if not segment:
            continue
        name = unquote_plus(segment.split("=", 1)[0]).casefold()
        if name.startswith("utm_") or name in TRACKING_PARAMS:
            continue
        kept.append(segment)
    return urlunsplit((scheme, host, path, "&".join(kept), ""))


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


class NewsItem(BaseModel):
    @model_validator(mode="before")
    @classmethod
    def unpack_source_details(cls, value):
        if hasattr(value, "get") and value.get("source_details"):
            return {**dict(value), **value["source_details"]}
        return value

    channel: Channel
    source: str
    # 标题可暂缺；Workflow 只在缺失时按 URL 解析补全，仍由基础过滤拦截补全失败的空标题。
    title: str = ""
    url: HttpUrl
    source_item_id: str | None = None
    # Server-attached query provenance; device payloads cannot set these fields.
    search_query: str | None = None
    search_tags: list[str] = Field(default_factory=list)
    source_excerpt: str = ""
    content: str = ""
    author: str | None = None
    published_at: datetime | None = None
    rank: int | None = None
    source_position: int | None = None
    source_updated_at: datetime | None = None
    version_summary: str = ""
    observed_at: AwareDatetime | None = Field(default_factory=lambda: datetime.now(UTC))


def _text(value):
    return value.replace("\x00", "").strip() if isinstance(value, str) else ""


def _source_item_id(value) -> str | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    return _text(value) or None


class _HTMLText(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []
        self.hidden = False

    def handle_starttag(self, tag, attrs):
        if tag in ("script", "style"):
            self.hidden = True

    def handle_endtag(self, tag):
        if tag in ("script", "style"):
            self.hidden = False

    def handle_data(self, data):
        if not self.hidden:
            self.parts.append(data)


def _html_text(value):
    parser = _HTMLText()
    parser.feed(_text(value))
    parser.close()
    return " ".join(" ".join(parser.parts).split())


def _feed_text(part):
    value = part.get("value")
    if part.get("type") in ("text/html", "application/xhtml+xml"):
        return _html_text(value)
    return _text(value)


def _published_at(value):
    try:
        if isinstance(value, (tuple, list)):
            return datetime.fromtimestamp(calendar.timegm(value), UTC)
        if isinstance(value, str) and value.strip().isdigit():
            value = int(value)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            seconds = value / 1000 if abs(value) >= 10**11 else value
            return datetime.fromtimestamp(seconds, UTC)
        if not _text(value):
            return None
        try:
            date = datetime.fromisoformat(value.strip())
        except ValueError:
            date = parsedate_to_datetime(value)
        return date.astimezone(UTC) if date.tzinfo else None
    except (OSError, TypeError, ValueError, OverflowError):
        return None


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

        url = row.get("url")
        if base_url and _text(url):
            try:
                url = urljoin(base_url, url.strip())
            except ValueError:
                url = None
        raw_rank = row.get("rank")
        try:
            rank = int(str(raw_rank))
        except ValueError:
            rank = None
        if rank is not None and not 1 <= rank <= 2_147_483_647:
            rank = None

        raw_date = row.get("published_at")
        published_at = _published_at(raw_date)
        try:
            item = NewsItem(
                channel=channel, source=source.id, title=_text(row.get("title")),
                source_item_id=_source_item_id(row.get("id")),
                url=url, source_excerpt=_text(row.get("source_excerpt")),
                content=_text(row.get("content")), author=_text(row.get("author")) or None,
                published_at=published_at, rank=rank, source_position=position,
                source_updated_at=_published_at(row.get("source_updated_at")),
                version_summary=_text(row.get("version_summary")),
                observed_at=observed_at,
            )
        except ValidationError as exc:
            fields = [str(error["loc"][0]) for error in exc.errors(include_input=False)]
            stats.reject(*(f"invalid_{field}" for field in fields), position=position)
            log_event(logger, logging.WARNING, "invalid_item_fields", source_id=source.id, position=position,
                      fields=list(fields))
            continue

        invalid = [field for field in ("source_excerpt", "content", "author")
                   if row.get(field) is not None and not isinstance(row[field], str)]
        if raw_rank not in (None, "") and rank is None:
            invalid.append("rank")
        if raw_date not in (None, "") and published_at is None:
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
        raise SourceError("NewsNow 缺少有效的状态或条目列表")

    def fields(entry, rank):
        extra = entry.get("extra")
        return {
            "id": entry.get("id"), "title": entry.get("title"), "url": entry.get("url"), "rank": rank,
            "source_excerpt": extra.get("hover") if isinstance(extra, dict) else None,
            "published_at": entry.get("pubDate"),
        }

    return _normalize(source, "newsnow", payload["items"], fields, stats=stats)


def parse_feed(source: Source, payload: bytes, base_url: str, *, stats: ParseStats | None = None) -> list[NewsItem]:
    if payload.decode("utf-8-sig", errors="replace").lstrip().startswith("{"):
        feed = json.loads(payload)
        if (not isinstance(feed, dict)
                or feed.get("version") not in ("https://jsonfeed.org/version/1", "https://jsonfeed.org/version/1.1")
                or not isinstance(feed.get("items"), list)):
            raise SourceError("JSON Feed 缺少有效的版本或条目列表")
        return _normalize(source, "feed", feed["items"], _json_feed_fields, base_url=base_url, stats=stats)

    feed = feedparser.parse(payload)
    if not feed.get("version") or (feed.get("bozo") and not feed.entries):
        raise SourceError("无法解析 RSS 或 Atom 订阅")
    if feed.get("bozo"):
        log_event(logger, logging.WARNING, "feed_format_warning", source_id=source.id)
    return _normalize(source, "feed", feed.entries, _xml_feed_fields, base_url=base_url, stats=stats)


def _xml_feed_fields(entry, _position):
    return {
        "id": entry.get("id"),
        "title": _feed_text(entry.get("title_detail", {"value": entry.get("title")})),
        "url": entry.get("link"),
        "source_excerpt": _feed_text(entry.get("summary_detail", {})),
        "content": "\n".join(_feed_text(part) for part in entry.get("content", [])),
        "author": entry.get("author"),
        "published_at": entry.get("published_parsed") or entry.get("published"),
    }


def _json_feed_fields(entry, _position):
    authors = entry.get("authors")
    if not isinstance(authors, list):
        authors = [entry.get("author")]
    names = [_text(author.get("name")) for author in authors if isinstance(author, dict)]
    return {
        "id": entry.get("id"),
        "title": entry.get("title"),
        "url": entry.get("url"),
        "source_excerpt": entry.get("summary"),
        "content": _text(entry.get("content_text")) or _html_text(entry.get("content_html")),
        "author": ", ".join(filter(None, names)),
        "published_at": entry.get("date_published"),
    }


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
        raise SourceError("OpenCLI 未返回成功状态和条目列表")

    def fields(entry, _position):
        row = {field: entry.get(key) for field, key in source.fields.items()}
        if not row.get("url") and source.url_template and row.get("id") is not None:
            row["url"] = source.url_template.replace("{id}", quote(str(row["id"]), safe=""))
        if source.title_limit is not None and isinstance(row.get("title"), str):
            row["title"] = row["title"][:source.title_limit]
        return row

    return _normalize(source, "opencli", payload["data"], fields, stats=stats)


class NoValidItemsError(SourceError):
    """来源返回了条目，但没有条目通过校验。"""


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
