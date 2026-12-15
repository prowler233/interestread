"""分析时按需复用正文，优先读取已授权平台详情，否则获取公开网页。"""
import ipaddress

from uuid import UUID

from pydantic import BaseModel, Field, HttpUrl, model_validator
from src.agent.models import StrictModel

from src.db.database import now
from src.news.parse import NewsItem, SourceError
from src.service.collection_service import check_collection_budget
from src.service.web_search_service import FETCH_ENDPOINT, resolve_search_connection, request_provider
from src.tools.news_tools import NewsTools
from src.news.enrich import item_identity
from src.news.collect import read_opencli_web, read_platform_detail
from config.crawl_settings import CrawlSettings
from src.service.source_service import executable_crawl, snapshot_crawl
from src.service.news_service import NewsNotFound, find_news_url, load_news_item


class PageContent(BaseModel):
    title: str = ""
    content: str


class ContentFetchArgs(StrictModel):
    news_item_id: UUID | None = Field(default=None, description="本人可访问资讯或本次候选的 UUID；与 url 二选一，另一个设为 null 或省略。")
    url: HttpUrl | None = Field(default=None, description="待获取资讯的公开 HTTP(S) URL；与 news_item_id 二选一，不接受带凭据或私有地址。")
    refresh: bool = Field(default=False, description="false：已有非空正文就复用；true：已有部分正文不足或还需详情，重新获取。同一调用重试仍复用已完成结果。")

    @model_validator(mode="after")
    def check_target(self):
        if (self.news_item_id is None) == (self.url is None):
            raise ValueError("news_item_id 和 url 必须且只能提供一个")
        return self


def public_url(url):
    """仅允许不带凭据的公开 HTTP(S) 链接，不依据原始采集渠道做限制。"""
    host = (url.host or "").rstrip(".")
    if url.username or url.password or host.endswith((".localhost", ".local", ".internal")):
        raise ValueError("不能读取私有或带凭据的链接")
    try:
        address = ipaddress.ip_address(host.strip("[]"))
    except ValueError:
        address = None
    if (address is not None and not address.is_global) or (address is None and "." not in host):
        raise ValueError("不能读取私有地址")
    return url


def detail_sources(snapshot, owner_id):
    if snapshot.get("collection") is None:
        return []
    return [source for source in snapshot_crawl(snapshot["collection"], owner_id).iter_sources()
            if source.enabled and source.adapter == "platforms" and source.detail is not None]


def opencli_web_hosts(snapshot, owner_id):
    if snapshot.get("collection") is None:
        return set()
    crawl = snapshot_crawl(snapshot["collection"], owner_id)
    return set(crawl.platforms.web_read_hosts) if crawl.enabled and crawl.platforms.enabled else set()


class ContentService:
    def __init__(self, store, *, transport=None):
        self.store, self.transport = store, transport

    async def _legacy_fetch(self, args, context):
        """已保存旧任务保持原参数及恢复语义，新任务使用 content_v2。"""
        store = self.store
        if not context or not context.idempotency_key or store.snapshot.get("content_fetch") != {"provider": "deepseek"}:
            raise ValueError("当前任务没有正文补取能力")
        if store.limits.get("cost_budget_usd") is not None or store.limits.get("max_collection_calls", 3) == 0:
            raise ValueError("当前任务费用或采集预算不允许正文补取")
        tools = NewsTools(store.sessions, store, owner_id=store.owner_id)
        row = await tools.news_row(args.news_item_id)
        item = NewsItem.model_validate({**row, "source": row.get("source_id", row.get("source"))})
        # 平台登录内容不能发送给公开网页读取服务，详情命令接入后再开放。
        reuse = bool(item.content.strip())
        if not reuse:
            if item.channel == "opencli":
                raise ValueError("平台正文需要已授权的详情读取命令，当前尚未接入")
            host = item.url.host or ""
            if item.url.username or item.url.password or "." not in host or host.endswith((".localhost", ".local", ".internal")):
                raise ValueError("不能补取私有或带凭据的链接")
            try:
                address = ipaddress.ip_address(host.strip("[]"))
            except ValueError:
                address = None
            if address is not None and not address.is_global:
                raise ValueError("不能补取私有地址")
            await resolve_search_connection(store)
            await check_collection_budget(store)
            page = PageContent.model_validate(await request_provider(store, FETCH_ENDPOINT, {"url": str(item.url)},
                                                                     transport=self.transport))
            if not page.content.strip():
                raise ValueError("来源未返回可用正文")
            # 保留原标题和 URL，避免补正文改变资讯身份；未知发布时间不使用抓取时间填充。
            item = item.model_copy(update={"content": page.content, "observed_at": now()})
        await store.retain_candidate_evidence([item], origin="existing" if reuse else "collected",
            library_ids={str(args.news_item_id)} if reuse and "source_id" in row else ())
        return {"news_item_id": str(args.news_item_id), "url": str(item.url), "title": item.title,
                "source_excerpt": item.source_excerpt[:500], "content": item.content[:3000],
                "content_length": len(item.content), "has_more": len(item.content) > 3000,
                "scope": "已取得的公开网页正文，可能不完整；不绕过登录或站点限制。"}

    async def _resolve_item(self, args):
        """按本人资讯、会话候选、空正文目标的顺序解析，保留实际来源身份。"""
        store = self.store
        if args.news_item_id is not None:
            async with store.sessions() as session:
                row = await load_news_item(session, args.news_item_id, owner_id=store.owner_id)
        else:
            public_url(args.url)
            row = await find_news_url(store.sessions, str(args.url), owner_id=store.owner_id)
        if row:
            library = NewsItem.model_validate({**row, "source": row["source_id"]})
            if args.refresh or library.content.strip():
                return library, {str(row["id"])}

        candidates = await NewsTools(store.sessions, store, owner_id=store.owner_id).candidate_items()
        if args.news_item_id is not None:
            candidate = candidates.get(str(args.news_item_id))
        else:
            candidate = max((item for item in candidates.values() if item.url == args.url),
                            key=lambda item: bool(item.content.strip()), default=None)
        if candidate and candidate.content.strip():
            return candidate, set()
        if row:
            return library, {str(row["id"])}
        if candidate:
            return candidate, set()
        if args.news_item_id is not None:
            raise NewsNotFound(args.news_item_id)
        return NewsItem(channel="web", source="public-page", title=str(args.url), url=args.url), set()

    async def fetch(self, args, context):
        """按任务协议保持恢复语义，新增任务按 URL 选择授权详情或公开网页读取。"""
        store = self.store
        capability = store.snapshot.get("content_fetch")
        if capability == {"provider": "deepseek"}:
            return await self._legacy_fetch(args, context)
        if not context or not context.idempotency_key or not capability or capability.get("protocol") != "content_v2":
            raise ValueError("当前任务没有正文获取能力")
        if store.limits.get("max_collection_calls", 3) == 0:
            raise ValueError("当前任务采集预算不允许正文获取")
        # 已落库的交付结果在中断后直接复用，包括主动补取已有正文的调用。
        state = await store.state()
        for evidence in state["evidence"].values():
            completed = evidence.get("content_fetch_results", {}).get(context.idempotency_key)
            if completed is not None:
                return completed
        item, library_ids = await self._resolve_item(args)
        from src.news.semantic import hydrate, candidates
        if store.snapshot.get("semantic_v1") and not args.refresh:
            item, = await hydrate([item],store.sessions,store.owner_id)
        method = "existing"
        if args.refresh or not item.content.strip():
            public_url(item.url)
            await check_collection_budget(store)
            # 可用来源来自原快照；当前配置只能撤销，不向旧任务增加详情执行能力。
            matching = [source for source in detail_sources(store.snapshot, store.owner_id)
                        if item.url.host in source.detail.url_hosts]
            active = None
            web_allowed = (item.url.scheme == "https" and item.url.port == 443
                           and item.url.host in opencli_web_hosts(store.snapshot, store.owner_id))
            if matching or web_allowed:
                current = CrawlSettings.load()
                allowed = executable_crawl(store.snapshot["collection"], current, store.owner_id)
                web_allowed = (web_allowed and current.enabled and current.platforms.enabled
                               and item.url.host in current.platforms.web_read_hosts)
                active = next((source for source in allowed.iter_sources()
                               if source.enabled and source.id in {entry.id for entry in matching}), None)
            public_provider = capability.get("public_provider") == "deepseek" and store.limits.get("cost_budget_usd") is None
            if active is not None:
                page = await read_platform_detail(allowed, active, str(item.url))
                updates = {key: getattr(page, key) for key in
                           ("content", "source_excerpt", "author", "published_at", "version_summary")
                           if getattr(page, key)}
                item = item.model_copy(update={**updates, "observed_at": now()})
                method = "opencli_detail"
            elif web_allowed:
                try:
                    content = await read_opencli_web(allowed, item.url)
                except (OSError, SourceError, ValueError, TimeoutError):
                    if not public_provider:
                        raise
                else:
                    item = item.model_copy(update={"content": content, "observed_at": now()})
                    method = "opencli_web"
            if method == "existing":
                if not public_provider:
                    raise ValueError("当前链接无已授权的 OpenCLI 详情或网页读取能力，且无可用的公开网页服务")
                page = PageContent.model_validate(await request_provider(
                    store, FETCH_ENDPOINT, {"url": str(item.url)}, transport=self.transport))
                if not page.content.strip():
                    raise ValueError("来源未返回可用正文")
                item = item.model_copy(update={"content": page.content, "observed_at": now()})
                method = "public_web"
        accepted, excerpts = await candidates(store,[item],store.snapshot.get("question"))
        if not accepted:
            raise ValueError("正文未达到调查问题的相关性阈值")
        item = accepted[0]
        output = {"news_item_id": str(item_identity(item, store.owner_id)), "url": str(item.url),
                  "title": item.title, "source_excerpt": item.source_excerpt[:500],
                  "content": excerpts.get(str(item.url),item.content[:3000]), "content_length": len(item.content),
                  "author": item.author, "published_at": item.published_at.isoformat() if item.published_at else None,
                  "version_summary": item.version_summary[:3000], "has_more": len(item.content) > len(excerpts.get(str(item.url),item.content[:3000])),
                  "retrieval_method": method,
                  "scope": "当前已取得的正文和详情，可能不完整；公开网页读取不具有平台登录权限。"}
        await store.retain_candidate_evidence([item], library_ids=library_ids if method == "existing" else (),
            origin="existing" if method == "existing" else "collected",
            content_request_key=context.idempotency_key, content_result=output)
        return output
