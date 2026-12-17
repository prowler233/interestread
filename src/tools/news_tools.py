"""只读资讯工具适配器；业务数据通过 news_service 读取。"""
from urllib.parse import urlsplit
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, Field, model_validator

from src.agent.models import StrictModel
from src.agent.tools import Tool, ToolRegistry
from src.service.news_service import get_news_history, list_news, list_news_sources, require_news_item, search_news_ranked


def align_delivery(original, clipped):
    """裁剪后按实际交付量修正候选统计、分页步长和正文续读标记。"""
    if "items" in original and len(clipped["items"]) < len(original["items"]):
        count = len(clipped["items"])
        if "statistics" in clipped and "returned_count" in clipped["statistics"]:
            clipped["statistics"]["returned_count"] = count
        if "has_more" in clipped:
            clipped["has_more"] = True
        if "offset" in clipped and "limit" in clipped:
            clipped["limit"] = count
    if "content" in original and "has_more" in clipped and len(clipped["content"]) < len(original["content"]):
        clipped["has_more"] = True


class LegacySearchArgs(StrictModel):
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


class SearchArgs(LegacySearchArgs):
    query: str = Field(min_length=1, max_length=200,
        description="1～12 个查询词，用空格或逗号分隔；任一词命中即可召回，覆盖更多词排序靠前。不做同义词或语义匹配。")
    limit: int = Field(default=5, ge=1, le=10, description="每页条数，默认 5，最多 10。")
    offset: int = Field(default=0, ge=0, le=10000, description="跳过的结果条数；下一页使用 offset + limit。")
    search_field: Literal["title", "content", "all"] = Field(default="all",
        description="匹配字段：title 仅标题；content 仅有效缓存正文；all 为库内标题、摘要及有效缓存正文。")
    source_id: str | None = Field(default=None, min_length=1, max_length=200,
        description="限定已采集来源 ID；null 表示不限定来源。")
    published_after: AwareDatetime | None = Field(default=None, description="发布时间下界，含端点，须带时区；未知发布时间不命中。")
    published_before: AwareDatetime | None = Field(default=None, description="发布时间上界，含端点，须带时区；未知发布时间不命中。")

    @model_validator(mode="after")
    def valid_query(self):
        from src.news.search import query_terms
        query_terms(self.query)
        return self


class SourcesArgs(StrictModel):
    limit: int = Field(default=10, ge=1, le=20, description="每页最多条数，默认 10，上限 20。")
    offset: int = Field(default=0, ge=0, le=10000, description="跳过的结果条数，默认 0。")


class NewsArgs(StrictModel):
    news_item_id: UUID = Field(description="工具返回的资讯 UUID；必须属于本人可访问资讯或当前任务候选。")


class ReadArgs(NewsArgs):
    offset: int = Field(default=0, ge=0, le=2000000, description="从第几个字符开始，0 为开头；有后续内容时继续增加 offset。")
    length: int = Field(default=3000, ge=1, le=5000, description="最多读取的字符数，默认 3000，最多 5000。")


class HistoryArgs(NewsArgs):
    source_id: str | None = Field(default=None, min_length=1, max_length=200, description="限定采集来源 ID；null 表示全部已观察来源。")
    limit: int = Field(default=10, ge=1, le=20, description="每页最多条数，默认 10，上限 20。")
    offset: int = Field(default=0, ge=0, le=10000)


class NewsTools(ToolRegistry):
    def __init__(self, sessions, store=None, *, owner_id=None, search_protocol="terms_v2"):
        self.sessions = sessions
        self.store = store
        self.owner_id = owner_id
        self.modern_search = search_protocol == "terms_v2"
        self.content_only = store is None or store.snapshot.get("content_output_protocol") == "content_only_v1"
        super().__init__((
            Tool(name="search_news", version="2" if self.modern_search else "1",
                 description=("检索本人已入库资讯和当前任务候选，不联网。支持多词字面匹配、来源和发布时间过滤。返回资讯 ID、标题、URL、原文命中片段、命中词、排序分数及分页信息；覆盖更多词、标题命中的结果优先。同分按最近观察时间排序。不是语义检索，分数不代表事实可信度，未知发布时间不命中时间条件。"
                    if self.modern_search else "按关键词检索已入库资讯的标题、摘要和正文；可限定来源和发布时间，支持分页。发布时间未知的资讯不会命中时间条件。"),
                 arguments=SearchArgs if self.modern_search else LegacySearchArgs, execute=self.search),
            Tool(name="read_news", description="分段读取本人可访问资讯或当前任务候选已取得的正文，offset 和 length 单位为字符；不访问原网页。",
                 arguments=ReadArgs, execute=self.read),
            Tool(name="news_history", description="查询本站采集观察记录与来源内排名；不提供历史正文。",
                 arguments=HistoryArgs, execute=self.history),
            Tool(name="paper_info", description="读取本站已采集的 arXiv/DOI 论文元数据；不补造作者、发表时间或同行评审状态。",
                 arguments=NewsArgs, execute=self.paper),
            Tool(name="list_sources", description="列出实际采集过的来源、资讯数量和观察时间范围；用于确认本站数据覆盖范围，支持分页。",
                 arguments=SourcesArgs, execute=self.sources),
        ))
        if self.modern_search and store is not None and "candidate_batch_size" in store.limits:
            self.tools["search_news"].description += f" 本次最多交付 {store.limits['candidate_batch_size']} 条，仍受 limit 上限约束；有已取得正文时一起返回片段。"

    async def search(self, args):
        if self.modern_search:
            from src.news.enrich import item_identity
            from src.news.search import search_fields, search_hit
            from src.news.parse import NewsItem
            candidates, cache_available = await self.candidate_pool(for_search=True)
            page = await search_news_ranked(self.sessions, query=args.query,
                limit=min(args.limit, self.store.limits.get("candidate_batch_size", 20)) if self.store else args.limit,
                offset=args.offset, search_field=args.search_field,
                source_id=args.source_id, published_after=args.published_after,
                published_before=args.published_before, candidates=candidates,
                owner_id=self.owner_id)
            excerpts = {}
            if self.store is not None:
                items = [NewsItem.model_validate({
                    **row,"source":row["source_id"],"observed_at":row.get("last_seen_at")
                }) for row in page["items"]]
                await self.store.retain_candidate_evidence(items,origin="candidate",library_ids={
                    str(row["id"]) for row in page["items"] if row["filter_status"] != "candidate"})
            hits = [search_hit(row,page["terms"],search_fields(args.search_field),content_only=self.content_only)
                    for row in page["items"]]
            if excerpts:
                for hit,item in zip(hits,items):
                    hit["content"] = excerpts[str(item.url)] if item.content else ""
            return {**page, "items": hits,
                    "scope": ("本人已采集资讯与当前任务候选；字面多词检索，不联网" if cache_available else
                              "候选缓存暂不可用，仅检索本人库内资讯与已保存快照，未覆盖仅存缓存的候选")}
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
        return {**page, "items": [{k: {**row, **row["source_details"]}.get(k) for k in fields} for row in page["items"]],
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
        items, _ = await self.candidate_pool()
        return items

    async def candidate_pool(self, *, for_search=False):
        from src.db.candidate_cache import CACHE_UNAVAILABLE, CandidateCache
        from src.news.parse import NewsItem
        if self.store is None:
            return {}, True
        available = True
        try:
            cache = CandidateCache(self.store.session_id)
            batches = await cache.batches()
            items = {}
            from src.news.enrich import item_identity
            for batch_key, batch in batches.items():
                if batch_key.startswith("body:"):
                    continue
                for item in batch.items:
                    key = str(item_identity(item, self.owner_id))
                    if key not in items or item.content.strip() or not items[key].content.strip():
                        items[key] = item
        except CACHE_UNAVAILABLE:
            items = {}
            batches = {}
            available = False
        state = await self.store.state()
        for key, value in state["evidence"].items():
            snapshot = value.get("library_snapshot") or value.get("snapshot")
            if snapshot and (not for_search or value.get("snapshot")):
                frozen = batches.get(snapshot.get("cache_key"))
                item = frozen.items[0] if frozen and frozen.items else NewsItem.model_validate(snapshot)
                if not item.content.strip() and value.get("snapshot"):
                    item = NewsItem.model_validate(value["snapshot"])
                if key not in items or item.content.strip() or not items[key].content.strip():
                    items[key] = item
        return items, available

    async def news_row(self, news_item_id):
        item = (await self.candidate_items()).get(str(news_item_id))
        if item is None:
            from src.news.parse import NewsItem
            from src.news.content_cache import hydrate
            row = await require_news_item(self.sessions, news_item_id, owner_id=self.owner_id)
            item, = await hydrate([NewsItem.model_validate({**row, "source": row["source_id"]})], self.owner_id)
            return {**row, "content": item.content, "content_length": len(item.content)}
        await self.store.retain_candidate_evidence([item], origin="existing")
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
        await self.store.retain_candidate_evidence(
            [items[row["news_item_id"]] for row in selected if row["news_item_id"] in items], origin="existing")
        return {"items": selected, "total": len(matching) + page["total"],
            "limit": args.limit, "offset": args.offset, "scope": "当前任务暂存候选与已入库资讯"}
