"""集中维护来源字段关系；所有入口先映射，再统一校验为 NewsItem。"""
import calendar
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from urllib.parse import quote, urljoin

from src.news.models import Channel, NewsItem


# 每个平台一张完整映射表；同一平台的搜索、热榜等命令共用，不推断其他列。
# fields 的键为统一字段，值为该平台实际返回的列名。
OPENCLI_MAPPINGS = {
    "github-trending": {"fields": {
        "title": "repo", "source_excerpt": "description", "url": "url", "rank": "rank",
    }},
    "hackernews": {"fields": {
        "id": "id", "title": "title", "url": "url", "author": "author", "rank": "rank",
    }, "url_template": "https://news.ycombinator.com/item?id={id}"},
    "reddit": {"fields": {
        "id": "id", "title": "title", "source_excerpt": "selftext", "content": "selftext",
        "version_summary": "selftext", "url": "url", "author": "author",
        "published_at": "created_utc", "rank": "rank", "source_updated_at": "source_updated_at",
    }},
    "twitter": {"fields": {
        "id": "id", "title": "text", "source_excerpt": "text", "content": "text",
        "version_summary": "text", "url": "url", "author": "author", "published_at": "created_at",
    }, "title_limit": 240},
    "bilibili": {"fields": {
        "id": "bvid", "title": "title", "source_excerpt": "desc", "url": "url", "author": "author",
    }},
    "jike": {"fields": {
        "id": "id", "title": "content", "source_excerpt": "content", "content": "content",
        "url": "url", "author": "author",
    }},
    "wikidata": {"fields": {
        "id": "id", "title": "label", "source_excerpt": "description", "url": "url",
    }},
    "steam": {"fields": {
        "id": "id", "title": "name", "source_excerpt": "summary", "url": "url",
    }},
    "1688": {"fields": {"id": "offer_id", "title": "title", "url": "item_url", "source_excerpt": "price_text", "author": "seller_name", "rank": "rank"}},
    "1point3acres": {"fields": {"id": "tid", "title": "title", "url": "url", "author": "author", "source_excerpt": "forum", "published_at": "postTime", "rank": "rank"}},
    "36kr": {"fields": {"title": "title", "url": "url", "published_at": "date", "rank": "rank"}},
    "51job": {"fields": {"id": "jobId", "title": "title", "url": "url", "author": "company", "source_excerpt": "salary", "published_at": "issueDate", "rank": "rank"}},
    "amazon": {"fields": {"id": "asin", "title": "title", "rank": "rank"}, "url_template": "https://www.amazon.com/dp/{id}"},
    "apple-podcasts": {"fields": {"id": "id", "title": "title", "url": "url", "author": "author", "source_excerpt": "genre"}},
    "archive": {"fields": {"id": "identifier", "title": "title", "url": "url", "author": "creator", "source_excerpt": "mediatype", "published_at": "date", "rank": "rank"}},
    "arxiv": {"fields": {"id": "id", "title": "title", "url": "url", "author": "authors", "source_excerpt": "primary_category", "published_at": "published"}},
    "baidu-scholar": {"fields": {"title": "title", "url": "url", "author": "authors", "source_excerpt": "journal", "rank": "rank"}},
    "bluesky": {"fields": {"id": "handle", "title": "name", "author": "handle", "source_excerpt": "description", "rank": "rank"}, "url_template": "https://bsky.app/profile/{id}"},
    "booking": {"fields": {"id": "slug", "title": "name", "url": "url", "source_excerpt": "country", "rank": "rank"}},
    "boss": {"fields": {"title": "name", "url": "url", "author": "company", "source_excerpt": "salary"}},
    "brave": {"fields": {"title": "title", "url": "url", "source_excerpt": "snippet", "rank": "rank"}},
    "cnki": {"fields": {"title": "title", "url": "url", "author": "authors", "source_excerpt": "journal", "published_at": "date", "rank": "rank"}},
    "confluence": {"fields": {"id": "id", "title": "title", "url": "url", "source_excerpt": "type", "published_at": "lastModified"}},
    "coupang": {"fields": {"id": "product_id", "title": "title", "url": "url", "source_excerpt": "price", "rank": "rank"}},
    "crates": {"fields": {"id": "name", "title": "name", "url": "url", "source_excerpt": "description", "published_at": "updated", "rank": "rank"}},
    "ctrip": {"fields": {"id": "id", "title": "name", "url": "url", "source_excerpt": "displayType", "rank": "rank"}},
    "dblp": {"fields": {"id": "key", "title": "title", "url": "url", "author": "authors", "source_excerpt": "venue", "rank": "rank"}},
    "dianping": {"fields": {"id": "shop_id", "title": "name", "url": "url", "source_excerpt": "cuisine", "rank": "rank"}},
    "dictionary": {"fields": {"id": "word", "title": "word", "source_excerpt": "definition"}, "url_template": "https://www.thefreedictionary.com/{id}"},
    "dockerhub": {"fields": {"id": "image", "title": "image", "url": "url", "source_excerpt": "description", "rank": "rank"}},
    "dongchedi": {"fields": {"id": "series_id", "title": "name", "url": "url", "source_excerpt": "brand", "rank": "rank"}},
    "douban": {"fields": {"title": "title", "url": "url", "source_excerpt": "abstract", "rank": "rank"}},
    "douyin": {"fields": {"title": "desc", "url": "url", "author": "author", "source_excerpt": "desc", "rank": "rank"}},
    "duckduckgo": {"fields": {"title": "title", "url": "url", "source_excerpt": "snippet", "rank": "rank"}},
    "facebook": {"fields": {"id": "index", "title": "title", "url": "url", "source_excerpt": "text", "rank": "index"}},
    "flathub": {"fields": {"id": "appId", "title": "name", "url": "url", "author": "developer", "source_excerpt": "summary", "published_at": "updatedAt", "rank": "rank"}},
    "gitee": {"fields": {"title": "name", "url": "url", "source_excerpt": "description", "author": "language", "rank": "rank"}},
    "gmail": {"fields": {"id": "threadId", "title": "subject", "author": "fromName", "source_excerpt": "snippet", "published_at": "date"}, "url_template": "https://mail.google.com/mail/u/0/#all/{id}"},
    "google": {"fields": {"title": "title", "url": "url", "source_excerpt": "snippet"}},
    "google-scholar": {"fields": {"title": "title", "url": "url", "author": "authors", "source_excerpt": "source", "rank": "rank"}},
    "gov-law": {"fields": {"id": "title", "title": "title", "source_excerpt": "department", "published_at": "publish_date", "rank": "rank"}, "url_template": "https://flk.npc.gov.cn/search.html?keyword={id}"},
    "gov-policy": {"fields": {"title": "title", "url": "url", "source_excerpt": "description", "published_at": "date", "rank": "rank"}},
    "hltv": {"fields": {"id": "id", "title": "title", "url": "url", "author": "author", "source_excerpt": "name", "published_at": "date", "rank": "rank"}},
    "hupu": {"fields": {"id": "tid", "title": "title", "url": "url", "author": "author", "source_excerpt": "forum", "rank": "rank"}},
    "imdb": {"fields": {"id": "id", "title": "title", "url": "url", "source_excerpt": "type", "rank": "rank"}},
    "indeed": {"fields": {"id": "id", "title": "title", "url": "url", "author": "company", "source_excerpt": "location", "rank": "rank"}},
    "instagram": {"fields": {"id": "username", "title": "name", "url": "url", "author": "username", "rank": "rank"}},
    "jd": {"fields": {"title": "title", "url": "url", "author": "shop", "source_excerpt": "price", "rank": "rank"}},
    "jianyu": {"fields": {"id": "project_code", "title": "title", "url": "url", "source_excerpt": "content_type", "published_at": "published_at", "rank": "rank"}},
    "jira": {"fields": {"id": "key", "title": "summary", "url": "url", "author": "assignee", "source_excerpt": "status", "source_updated_at": "updated"}},
    "linkedin": {"fields": {"title": "title", "url": "url", "author": "company", "source_excerpt": "location", "published_at": "listed", "rank": "rank"}},
    "linkedin-learning": {"fields": {"title": "title", "url": "url", "author": "instructor", "source_excerpt": "difficulty", "rank": "rank"}},
    "linux-do": {"fields": {"title": "title", "url": "url", "source_excerpt": "views", "rank": "rank"}},
    "maven": {"fields": {"id": "coordinate", "title": "coordinate", "url": "url", "source_excerpt": "latestVersion", "published_at": "lastPublished", "rank": "rank"}},
    "mdn": {"fields": {"title": "title", "url": "url", "source_excerpt": "summary", "rank": "rank"}},
    "medium": {"fields": {"title": "title", "url": "url", "author": "author", "published_at": "date", "rank": "rank"}},
    "mubu": {"fields": {"id": "id", "title": "name", "source_excerpt": "snippet", "author": "path"}, "url_template": "https://mubu.com/doc/{id}"},
    "nowcoder": {"fields": {"id": "id", "title": "title", "url": "url", "author": "author", "source_excerpt": "content", "published_at": "time", "rank": "rank"}},
    "npm": {"fields": {"id": "name", "title": "name", "url": "url", "author": "publisher", "source_excerpt": "description", "published_at": "updated", "rank": "rank"}},
    "nuget": {"fields": {"id": "id", "title": "title", "url": "url", "author": "authors", "source_excerpt": "description", "rank": "rank"}},
    "oeis": {"fields": {"id": "id", "title": "name", "url": "url", "author": "author", "source_excerpt": "preview", "published_at": "created", "rank": "rank"}},
    "openalex": {"fields": {"id": "id", "title": "title", "url": "url", "author": "firstAuthor", "source_excerpt": "venue", "rank": "rank"}},
    "openreview": {"fields": {"id": "id", "title": "title", "url": "url", "author": "authors", "source_excerpt": "venue", "published_at": "pdate", "rank": "rank"}},
    "packagist": {"fields": {"id": "package", "title": "package", "url": "url", "source_excerpt": "description", "rank": "rank"}},
    "pinduoduo": {"fields": {"id": "goods_id", "title": "title", "url": "url", "source_excerpt": "price_label", "rank": "rank"}},
    "pixiv": {"fields": {"id": "illust_id", "title": "title", "url": "url", "author": "author", "source_excerpt": "tags", "rank": "rank"}},
    "powerchina": {"fields": {"title": "title", "url": "url", "source_excerpt": "content_type", "published_at": "publish_time", "rank": "rank"}},
    "pubmed": {"fields": {"id": "pmid", "title": "title", "url": "url", "author": "authors", "source_excerpt": "journal", "rank": "rank"}},
    "rednote": {"fields": {"title": "title", "url": "url", "author": "author", "published_at": "published_at", "rank": "rank"}},
    "reuters": {"fields": {"title": "title", "url": "url", "author": "authors", "source_excerpt": "section", "published_at": "date", "rank": "rank"}},
    "rubygems": {"fields": {"id": "gem", "title": "gem", "url": "url", "author": "authors", "source_excerpt": "info", "rank": "rank"}},
    "semanticscholar": {"fields": {"id": "paperId", "title": "title", "url": "url", "author": "firstAuthor", "source_excerpt": "doi", "rank": "rank"}},
    "sinablog": {"fields": {"title": "title", "url": "url", "author": "author", "source_excerpt": "description", "published_at": "date", "rank": "rank"}},
    "smzdm": {"fields": {"title": "title", "url": "url", "author": "mall", "source_excerpt": "price", "published_at": "updated_at", "rank": "rank"}},
    "spotify": {"fields": {"id": "track", "title": "track", "author": "artist", "source_excerpt": "album"}, "url_template": "https://open.spotify.com/search/{id}"},
    "stackoverflow": {"fields": {"id": "id", "title": "title", "url": "url", "author": "author", "source_excerpt": "tags", "published_at": "creation_date", "rank": "rank"}},
    "substack": {"fields": {"title": "title", "url": "url", "author": "author", "source_excerpt": "description", "published_at": "date", "rank": "rank"}},
    "taobao": {"fields": {"id": "item_id", "title": "title", "url": "url", "author": "shop", "source_excerpt": "price", "rank": "rank"}},
    "tieba": {"fields": {"id": "id", "title": "title", "url": "url", "author": "author", "source_excerpt": "forum", "published_at": "time", "rank": "rank"}},
    "tiktok": {"fields": {"title": "desc", "url": "url", "author": "author", "source_excerpt": "desc", "rank": "rank"}},
    "trip": {"fields": {"id": "cityId", "title": "name", "source_excerpt": "country", "rank": "rank"}, "url_template": "https://www.trip.com/hotels/list?city={id}"},
    "tvmaze": {"fields": {"id": "id", "title": "name", "url": "url", "author": "network", "source_excerpt": "summary", "published_at": "premiered", "rank": "rank"}},
    "upwork": {"fields": {"id": "id", "title": "title", "url": "url", "source_excerpt": "skills", "published_at": "publishedOn", "rank": "rank"}},
    "wanfang": {"fields": {"title": "title", "url": "url", "author": "authors", "source_excerpt": "source", "rank": "rank"}},
    "weibo": {"fields": {"id": "id", "title": "title", "url": "url", "author": "author", "published_at": "time", "rank": "rank"}},
    "weixin": {"fields": {"title": "title", "url": "url", "source_excerpt": "summary", "published_at": "publish_time", "rank": "rank"}},
    "weread": {"fields": {"id": "bookId", "title": "title", "url": "url", "author": "author", "rank": "rank"}},
    "weread-official": {"fields": {"id": "bookId", "title": "title", "url": "link", "author": "author", "source_excerpt": "intro", "rank": "rank"}},
    "wikipedia": {"fields": {"title": "title", "url": "url", "source_excerpt": "snippet"}},
    "xianyu": {"fields": {"id": "item_id", "title": "title", "url": "url", "source_excerpt": "price", "rank": "rank"}},
    "xiaohongshu": {"fields": {"title": "title", "url": "url", "author": "author", "published_at": "published_at", "rank": "rank"}},
    "xueqiu": {"fields": {"id": "symbol", "title": "name", "url": "url", "source_excerpt": "exchange"}},
    "yahoo": {"fields": {"title": "title", "url": "url", "source_excerpt": "snippet", "rank": "rank"}},
    "youtube": {"fields": {"id": "video_id", "title": "title", "url": "url", "author": "channel", "published_at": "published", "rank": "rank"}},
    "zhihu": {"fields": {"title": "title", "url": "url", "author": "author", "source_excerpt": "type", "rank": "rank"}},
    "zlibrary": {"fields": {"title": "title", "url": "url", "author": "author", "rank": "rank"}},
    "zsxq": {"fields": {"id": "topic_id", "title": "title", "url": "url", "author": "author", "source_excerpt": "group", "published_at": "time"}},
}


def opencli_fields(source, entry, _position):
    """只读取当前平台映射表声明的列；旧配置可显式覆盖。"""
    mapping = OPENCLI_MAPPINGS.get(source.site, {})
    fields = {**mapping.get("fields", {}), **source.fields}
    row = {field: entry.get(key) for field, key in fields.items()}
    template = source.url_template or mapping.get("url_template")
    if not row.get("url") and template and row.get("id") is not None:
        row["url"] = template.replace("{id}", quote(str(row["id"]), safe=""))
    title_limit = source.title_limit if source.title_limit is not None else mapping.get("title_limit")
    if title_limit is not None and isinstance(row.get("title"), str):
        row["title"] = row["title"][:title_limit]
    return row


def newsnow_fields(entry, position):
    extra = entry.get("extra")
    return {
        "id": entry.get("id"), "title": entry.get("title"), "url": entry.get("url"), "rank": position,
        "source_excerpt": extra.get("hover") if isinstance(extra, dict) else None,
        "published_at": entry.get("pubDate"),
    }


def to_news_item(row, *, channel: Channel, source_id: str, position: int,
                 observed_at: datetime, base_url: str | None = None) -> NewsItem:
    """所有来源共用的最终转换：清理文本、链接、排名和时间并校验统一模型。"""
    url = row.get("url")
    if base_url and _text(url):
        try:
            url = urljoin(base_url, url.strip())
        except ValueError:
            url = None
    try:
        rank = int(str(row.get("rank")))
    except ValueError:
        rank = None
    if rank is not None and not 1 <= rank <= 2_147_483_647:
        rank = None
    source_item_id = row.get("id")
    if isinstance(source_item_id, int) and not isinstance(source_item_id, bool):
        source_item_id = str(source_item_id)
    return NewsItem(
        channel=channel, source=source_id, title=_text(row.get("title")), url=url,
        source_item_id=_text(source_item_id) or None,
        source_excerpt=_text(row.get("source_excerpt")), content=_text(row.get("content")),
        author=_text(row.get("author")) or None, published_at=_published_at(row.get("published_at")),
        rank=rank, source_position=position, source_updated_at=_published_at(row.get("source_updated_at")),
        version_summary=_text(row.get("version_summary")), observed_at=observed_at,
    )


def _text(value):
    return value.replace("\x00", "").strip() if isinstance(value, str) else ""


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
