"""服务商自身的全网搜索工具；不接受模型指定服务地址、凭据或 HTTP 参数。"""
from pydantic import Field, field_validator

from src.agent.models import StrictModel
from src.agent.tools import Tool, ToolRegistry
from src.service.web_search_service import ProviderWebSearch
from src.service.content_service import ContentService, ContentFetchArgs, detail_sources, opencli_web_hosts
from src.tools.news_tools import NewsArgs


class WebSearchArgs(StrictModel):
    query: str = Field(min_length=1, max_length=128,
        description="全网查询词，可使用 site:、引号、after:、before: 等服务商支持的搜索语法。")
    limit: int = Field(default=5, ge=1, le=10, description="最多返回的搜索结果条数，默认 5，上限 10。")

    @field_validator("query", mode="before")
    @classmethod
    def clean_query(cls, value):
        return value.strip() if isinstance(value, str) else value


class WebTools(ToolRegistry):
    def __init__(self, store):
        async def unavailable(args):
            raise ValueError("信息获取需要服务器生成的执行上下文")
        tools = []
        budget = store.limits.get("max_collection_calls", 3) != 0
        public_budget = budget and store.limits.get("cost_budget_usd") is None
        if store.snapshot.get("provider_search") == {"provider": "deepseek"} and public_budget:
            tools.append(Tool(name="web_search", arguments=WebSearchArgs, execute=unavailable,
                execute_with_context=ProviderWebSearch(store).search, timeout_seconds=store.limits.get("collection_timeout", 120),
                description="按关键词检索全网公开网页。返回资讯 ID、标题、URL 和搜索摘要，可用正文可能缺失；摘要未经原网页独立核验。site: 限定公开网页范围，不具备平台登录态或内部搜索覆盖。共用采集配额，外部按次费用未知。"))
        capability = store.snapshot.get("content_fetch") or {}
        owner_id = getattr(store, "owner_id", None)
        web_hosts = opencli_web_hosts(store.snapshot, owner_id) if capability.get("protocol") == "content_v2" else set()
        if capability == {"provider": "deepseek"} and public_budget:
            tools.append(Tool(name="fetch_news_content", arguments=NewsArgs, execute=unavailable,
                execute_with_context=ContentService(store).fetch, timeout_seconds=store.limits.get("collection_timeout", 120),
                description="按 news_item_id 为当前任务候选或本人可访问资讯补取公开网页正文；不接受自由 URL。已有正文直接复用，返回正文片段、长度及 has_more。平台登录内容/详情命令尚不支持，不保证完整正文。仅按需调用，共用采集预算，可能按次计费。"))
        elif capability.get("protocol") == "content_v2" and budget and (
                (capability.get("public_provider") == "deepseek" and public_budget)
                or web_hosts or detail_sources(store.snapshot, owner_id)):
            hosts = sorted({host for source in detail_sources(store.snapshot, getattr(store, "owner_id", None))
                            for host in source.detail.url_hosts})
            routes = ("可尝试的授权平台详情主机：" + "、".join(hosts) + "，执行前复核权限。"
                      if hosts else "本任务无平台详情命令授权。")
            if web_hosts:
                routes += " 已授权 OpenCLI 网页阅读主机：" + "、".join(sorted(web_hosts)) + "。"
            routes += ("本任务允许公开网页读取。" if capability.get("public_provider") == "deepseek" and public_budget
                       else "本任务不具备公开网页读取能力。")
            tools.append(Tool(name="fetch_news_content", version="2", arguments=ContentFetchArgs, execute=unavailable,
                execute_with_context=ContentService(store).fetch, timeout_seconds=store.limits.get("collection_timeout", 120),
                description="按资讯 ID 或 URL 获取正文及可用详情。默认复用已有正文，refresh=true 可继续补取部分正文。联网时依次检查已授权平台详情、OpenCLI 网页阅读及公开网页服务。返回资讯 ID、正文片段、可用作者/时间、版本信息、retrieval_method 与 has_more。共用采集配额，不保证全文或评论覆盖。" + routes))
        if "candidate_batch_size" in store.limits:
            for tool in tools:
                if tool.name == "web_search":
                    tool.description += f" 本次最多交付 {store.limits['candidate_batch_size']} 条，仍受 limit 上限约束。"
        super().__init__(tools)
