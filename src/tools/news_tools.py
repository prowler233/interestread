"""只读资讯工具适配器；业务数据通过 news_service 读取。"""
from urllib.parse import urlsplit
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, model_validator

from src.agent.models import StrictModel
from src.agent.tools import Tool, ToolRegistry
from src.service.news_service import get_news_history, list_news, list_news_sources, require_news_item


class SearchArgs(StrictModel):
    query: str = Field(min_length=1, max_length=200)
    limit: int = Field(default=5, ge=1, le=10)
    offset: int = Field(default=0, ge=0, le=10000)
    search_field: Literal["title", "content", "all"] = "all"
    source_id: str | None = Field(default=None, min_length=1, max_length=200)
    published_after: AwareDatetime | None = None
    published_before: AwareDatetime | None = None

    @model_validator(mode="after")
    def valid_time_range(self):
        if self.published_after and self.published_before and self.published_after > self.published_before:
            raise ValueError("发布时间范围的起点不能晚于终点")
        return self


class SourcesArgs(StrictModel):
    limit: int = Field(default=10, ge=1, le=20)
    offset: int = Field(default=0, ge=0, le=10000)


class NewsArgs(StrictModel):
    news_item_id: UUID


class ReadArgs(NewsArgs):
    offset: int = Field(default=0, ge=0, le=2000000)
    length: int = Field(default=3000, ge=1, le=5000)


class HistoryArgs(NewsArgs):
    source_id: str | None = Field(default=None, min_length=1, max_length=200)
    limit: int = Field(default=10, ge=1, le=20)
    offset: int = Field(default=0, ge=0, le=10000)


class NewsTools(ToolRegistry):
    def __init__(self, sessions, store=None, *, owner_id=None):
        self.sessions = sessions
        self.store = store
        self.owner_id = owner_id
        super().__init__((
            Tool(name="search_news", description="按关键词检索已入库资讯的标题、摘要和正文；可限定来源和发布时间，支持分页。发布时间未知的资讯不会命中时间条件。",
                 arguments=SearchArgs, execute=self.search),
            Tool(name="read_news", description="分段读取本人可访问资讯或当前任务候选已取得的正文，offset 和 length 单位为字符；不访问原网页。",
                 arguments=ReadArgs, execute=self.read),
            Tool(name="news_history", description="查询本站采集观察记录与来源内排名；不提供历史正文。",
                 arguments=HistoryArgs, execute=self.history),
            Tool(name="paper_info", description="读取本站已采集的 arXiv/DOI 论文元数据；不补造作者、发表时间或同行评审状态。",
                 arguments=NewsArgs, execute=self.paper),
            Tool(name="list_sources", description="列出实际采集过的来源、资讯数量和观察时间范围；用于确认本站数据覆盖范围，支持分页。",
                 arguments=SourcesArgs, execute=self.sources),
        ))

    async def search(self, args):
        if self.store is not None:
            return await self.search_candidates(args)
        page = await list_news(self.sessions, status=None, source_id=args.source_id, q=args.query,
            limit=args.limit, offset=args.offset, search_field=args.search_field,
            published_after=args.published_after, published_before=args.published_before, owner_id=self.owner_id)
        return {**page, "items": [{
            "news_item_id": row["id"], "url": row["url"], "title": row["title"][:1000],
            "source_excerpt": row["source_excerpt"][:500], "published_at": row["published_at"],
            "filter_status": row["filter_status"], "source_id": row["source_id"],
        } for row in page["items"]], "scope": "本站已采集资讯，非全网搜索"}

    async def sources(self, args):
        page = await list_news_sources(self.sessions, limit=args.limit, offset=args.offset, owner_id=self.owner_id)
        return {**page, "scope": "实际采集记录；不代表来源当前可用，观察时间不等于发布时间"}

    async def read(self, args):
        row = await self.news_row(args.news_item_id)
        content = row["content"][args.offset:args.offset + args.length]
        return {"news_item_id": row["id"], "url": row["url"], "title": row["title"][:1000],
                "source_excerpt": row["source_excerpt"][:500], "content": content,
                "offset": args.offset, "content_length": row["content_length"],
                "has_more": args.offset + len(content) < row["content_length"],
                "published_at": row["published_at"], "first_seen_at": row["first_seen_at"]}

    async def history(self, args):
        page = await get_news_history(self.sessions, args.news_item_id, source_id=args.source_id,
                                     limit=args.limit, offset=args.offset, owner_id=self.owner_id)
        fields = ("run_id", "source_id", "observed_at", "rank", "source_position", "content_hash")
        return {**page, "items": [{k: row[k] for k in fields} for row in page["items"]],
                "scope": "采集观察时间不等于发布时间；正文指纹不能还原历史正文"}

    async def paper(self, args):
        row = await self.news_row(args.news_item_id)
        hostname = (urlsplit(row["url"]).hostname or "").lower()
        if hostname not in ("arxiv.org", "www.arxiv.org", "doi.org", "dx.doi.org", "export.arxiv.org"):
            raise ValueError("该资讯没有可识别的 arXiv 或 DOI 论文链接")
        return {"news_item_id": row["id"], "url": row["url"], "title": row["title"][:1000],
                "author": row["author"], "published_at": row["published_at"],
                "source_excerpt": row["source_excerpt"][:1000], "version_summary": row["version_summary"][:1000],
                "scope": "仅本站已采集元数据；不保证全文完整或已经同行评审"}

    async def candidate_items(self):
        from src.db.candidate_cache import CandidateCache
        from src.news.parse import NewsItem
        if self.store is None:
            return {}
        from redis.exceptions import RedisError
        try:
            items = await CandidateCache(self.store.session_id).items(owner_id=self.owner_id)
        except (RedisError, OSError, TimeoutError):
            items = {}
        state = await self.store.state()
        for key, value in state["evidence"].items():
            if value.get("snapshot"):
                items[key] = NewsItem.model_validate(value["snapshot"])
        return items

    async def news_row(self, news_item_id):
        item = (await self.candidate_items()).get(str(news_item_id))
        if item is None:
            return await require_news_item(self.sessions, news_item_id, owner_id=self.owner_id)
        await self.store.retain_candidate_evidence([item])
        return {**item.model_dump(), "id": news_item_id, "url": str(item.url),
            "content_length": len(item.content), "first_seen_at": item.observed_at}

    async def search_candidates(self, args):
        from src.service.news_service import list_news
        items = await self.candidate_items()
        matching = []
        for key, item in items.items():
            text = item.title if args.search_field == "title" else item.content if args.search_field == "content" else "\n".join((item.title, item.source_excerpt, item.content))
            if args.query.casefold() not in text.casefold() or (args.source_id and args.source_id != item.source):
                continue
            if args.published_after and (not item.published_at or item.published_at < args.published_after):
                continue
            if args.published_before and (not item.published_at or item.published_at > args.published_before):
                continue
            matching.append((key, item))
        # 暂存候选优先，数据库分页保持稳定；按身份去重，最终总数排除重复身份。
        page = await list_news(self.sessions, status=None, source_id=args.source_id, q=args.query,
            limit=args.limit, offset=max(0, args.offset-len(matching)), search_field=args.search_field,
            published_after=args.published_after, published_before=args.published_before, exclude_ids=items.keys(), owner_id=self.owner_id)
        staged = [{"news_item_id": key, "url": str(item.url), "title": item.title[:1000],
            "source_excerpt": item.source_excerpt[:500], "published_at": item.published_at,
            "filter_status": "candidate", "source_id": item.source} for key, item in matching]
        saved = [{"news_item_id": str(row["id"]), "url": row["url"], "title": row["title"][:1000],
            "source_excerpt": row["source_excerpt"][:500], "published_at": row["published_at"],
            "filter_status": row["filter_status"], "source_id": row["source_id"]}
            for row in page["items"] if str(row["id"]) not in items]
        selected = (staged[args.offset:] + saved)[:args.limit]
        await self.store.retain_candidate_evidence([items[row["news_item_id"]] for row in selected if row["news_item_id"] in items])
        return {"items": selected, "total": len(matching) + page["total"],
            "limit": args.limit, "offset": args.offset, "scope": "当前任务暂存候选与已入库资讯"}
