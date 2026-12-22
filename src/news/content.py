"""分析时按需复用已取得正文，否则通过公开网页服务补取。"""
import ipaddress

from uuid import UUID

from pydantic import BaseModel, Field, HttpUrl, model_validator
from src.analysis.agent.models import StrictModel

from src.db.database import now
from src.news.models import NewsItem
from src.sources.collection import check_collection_budget
from src.news.web_search import FETCH_ENDPOINT, request_provider
from src.analysis.tools.news_tools import NewsTools
from src.news.identity import item_identity
from src.news.library import NewsNotFound, find_news_url, load_news_item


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


class ContentService:
    def __init__(self, store, *, transport=None):
        self.store, self.transport = store, transport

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
            if not args.refresh and not library.content.strip():
                from src.news.content_cache import hydrate
                library, = await hydrate([library], store.owner_id)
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
        from src.news.content_cache import hydrate
        if not args.refresh:
            item, = await hydrate([item], store.owner_id)
        method = "existing"
        if args.refresh or not item.content.strip():
            public_url(item.url)
            await check_collection_budget(store)
            public_provider = capability.get("public_provider") == "deepseek" and store.limits.get("cost_budget_usd") is None
            if not public_provider:
                raise ValueError("当前任务没有可用的公开网页读取能力")
            page = PageContent.model_validate(await request_provider(
                store, FETCH_ENDPOINT, {"url": str(item.url)}, transport=self.transport))
            if not page.content.strip():
                raise ValueError("来源未返回可用正文")
            item = item.model_copy(update={"content": page.content, "observed_at": now()})
            method = "public_web"
        excerpt = item.content[:3000]
        output = {"news_item_id": str(item_identity(item, store.owner_id)), "url": str(item.url),
                  "title": item.title, "source_excerpt": item.source_excerpt[:500],
                  "content": excerpt, "content_length": len(item.content),
                  "author": item.author, "published_at": item.published_at.isoformat() if item.published_at else None,
                  "version_summary": item.version_summary[:3000], "has_more": len(item.content) > len(excerpt),
                  "retrieval_method": method,
                  "scope": "当前已取得的正文和详情，可能不完整；公开网页读取不具有平台登录权限。"}
        await store.retain_candidate_evidence([item], library_ids=library_ids if method == "existing" else (),
            origin="existing" if method == "existing" else "collected",
            content_request_key=context.idempotency_key, content_result=output)
        return output
