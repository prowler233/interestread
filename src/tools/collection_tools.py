"""把现有采集器接入分析循环，只允许使用任务快照中的服务器来源。"""
from pydantic import Field

from src.agent.models import StrictModel
from src.agent.tools import Tool, ToolRegistry
from src.service.collection_service import SupplementaryCollection


class CollectArgs(StrictModel):
    source_ids: list[str] = Field(min_length=1, max_length=3)
    query: str = Field(min_length=1, max_length=200)
    limit: int = Field(default=10, ge=1, le=20)


class CatalogArgs(StrictModel):
    pass


class CollectionTools(ToolRegistry):
    def __init__(self, store):
        service = SupplementaryCollection(store)
        async def unavailable(args):
            raise ValueError("采集工具需要服务器生成的执行上下文")
        async def catalog(args):
            return service.catalog()
        super().__init__((
            Tool(name="list_collection_sources", description="查看本任务允许补采的来源及是否支持关键词搜索；与已采集来源列表不同。",
                 arguments=CatalogArgs, execute=catalog),
            Tool(name="collect_news", description="发现证据缺口时，指定允许的来源与关键词补充采集并入库，返回可引用资讯。搜索来源按 query 检索，RSS/热榜刷新后按关键词匹配。不是全网搜索；失败应换来源或说明限制。相同参数复用本任务已保存结果。",
                 arguments=CollectArgs, execute=unavailable, execute_with_context=service.collect,
                 timeout_seconds=store.limits.get("collection_timeout", 120)),
        ))
