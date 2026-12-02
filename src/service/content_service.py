"""仅在分析工具调用时，为已取得且有访问权的资讯补取公开网页正文。"""
import ipaddress

from pydantic import BaseModel

from src.db.database import now
from src.news.parse import NewsItem
from src.service.collection_service import check_collection_budget
from src.service.web_search_service import FETCH_ENDPOINT, provider_connection, request_provider
from src.tools.news_tools import NewsTools


class PageContent(BaseModel):
    title: str = ""
    content: str


class ContentService:
    def __init__(self, store, *, transport=None):
        self.store, self.transport = store, transport

    async def fetch(self, args, context):
        store = self.store
        if not context or not context.idempotency_key or store.snapshot.get("content_fetch") != {"provider": "deepseek"}:
            raise ValueError("当前任务没有正文补取能力")
        if store.limits.get("cost_budget_usd") is not None or store.limits.get("max_collection_calls", 3) == 0:
            raise ValueError("当前任务费用或采集预算不允许正文补取")
        tools = NewsTools(store.sessions, store, owner_id=store.owner_id)
        row = await tools.news_row(args.news_item_id)
        item = NewsItem.model_validate({**row, "source": row.get("source_id", row.get("source"))})
        # 平台登录内容不能发送给公开网页读取服务，详情命令接入后再开放。
        if not item.content.strip():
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
            provider_connection()
            await check_collection_budget(store)
            page = PageContent.model_validate(await request_provider(store, FETCH_ENDPOINT, {"url": str(item.url)},
                                                                     transport=self.transport))
            if not page.content.strip():
                raise ValueError("来源未返回可用正文")
            # 保留原标题和 URL，避免补正文改变资讯身份；未知发布时间不使用抓取时间填充。
            item = item.model_copy(update={"content": page.content, "observed_at": now()})
        await store.retain_candidate_evidence([item])
        return {"news_item_id": str(args.news_item_id), "url": str(item.url), "title": item.title,
                "source_excerpt": item.source_excerpt[:500], "content": item.content[:3000],
                "content_length": len(item.content), "has_more": len(item.content) > 3000,
                "scope": "已取得的公开网页正文，可能不完整；不绕过登录或站点限制。"}
