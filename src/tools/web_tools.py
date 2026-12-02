"""服务商自身的全网搜索工具；不接受模型指定服务地址、凭据或 HTTP 参数。"""
from pydantic import Field, field_validator

from src.agent.models import StrictModel
from src.agent.tools import Tool, ToolRegistry
from src.service.web_search_service import ProviderWebSearch
from src.service.content_service import ContentService
from src.tools.news_tools import NewsArgs


class WebSearchArgs(StrictModel):
    query: str = Field(min_length=1, max_length=128,
        description="全网查询词，可使用 site:、引号、after:、before: 等服务商支持的搜索语法。")
    limit: int = Field(default=5, ge=1, le=10)

    @field_validator("query", mode="before")
    @classmethod
    def clean_query(cls, value):
        return value.strip() if isinstance(value, str) else value


class WebTools(ToolRegistry):
    def __init__(self, store):
        if (store.snapshot.get("provider_search") != {"provider": "deepseek"} or
                store.limits.get("max_collection_calls", 3) == 0 or store.limits.get("cost_budget_usd") is not None):
            super().__init__(())
            return
        async def unavailable(args):
            raise ValueError("全网搜索需要服务器生成的执行上下文")
        tools = [Tool(name="web_search", arguments=WebSearchArgs, execute=unavailable,
            execute_with_context=ProviderWebSearch(store).search, timeout_seconds=store.limits.get("collection_timeout", 120),
            description="使用现有 DeepSeek API Key 检索公开网页。query 为查询词，可包含 site:、after:、before: 等语法；limit 限制返回条数。返回资讯 ID、标题、URL 和搜索摘要；新任务不请求逐条正文，摘要未经原网页独立核验。site: 限定网页检索范围，不表示平台内部覆盖。结果为待引用候选，最终引用后入库；共用补采配额，按次费用当前标记未知。")]
        if store.snapshot.get("content_fetch") == {"provider": "deepseek"}:
            tools.append(Tool(name="fetch_news_content", arguments=NewsArgs, execute=unavailable,
                execute_with_context=ContentService(store).fetch, timeout_seconds=store.limits.get("collection_timeout", 120),
                description="按 news_item_id 为当前任务候选或本人可访问资讯补取公开网页正文；不接受自由 URL。已有正文直接复用，返回正文片段、长度及 has_more。平台登录内容/详情命令尚不支持，不保证完整正文。仅按需调用，共用采集预算，可能按次计费。"))
        super().__init__(tools)
