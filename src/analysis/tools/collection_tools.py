"""把现有采集器接入分析循环，只允许使用任务快照中的服务器来源。"""
from typing import Literal

from pydantic import Field, create_model, field_validator

from src.analysis.agent.models import StrictModel
from src.analysis.agent.tools import Tool, ToolRegistry
from src.sources.collection import SupplementaryCollection


class CollectArgs(StrictModel):
    source_ids: list[str] = Field(min_length=1, max_length=3)
    query: str = Field(min_length=1, max_length=200)
    limit: int = Field(default=10, ge=1, le=20)


class CatalogArgs(StrictModel):
    pass


class RefreshArgs(StrictModel):
    source_ids: list[str] = Field(min_length=1, max_length=3, description="从本工具公开的来源 ID 中选择 1～3 个。")
    keyword: str | None = Field(default=None, min_length=1, max_length=200,
        description="可选：拉取后对标题、摘要及正文做子串过滤；null 表示直接获取最新列表。")
    limit: int = Field(default=10, ge=1, le=20, description="每个来源最多获取的条数，默认 10，最多 20；实际还受来源上限限制。")

    @field_validator("keyword", mode="before")
    @classmethod
    def clean_keyword(cls, value):
        return value.strip() or None if isinstance(value, str) else value


class SearchSourceArgs(StrictModel):
    source_ids: list[str] = Field(min_length=1, max_length=3, description="从本工具公开的来源 ID 中选择 1～3 个。")
    query: str = Field(min_length=1, max_length=200, description="传给来源原生搜索接口的查询词。")
    limit: int = Field(default=10, ge=1, le=20, description="每个来源最多获取的条数，默认 10，最多 20；实际还受来源上限限制。")

    @field_validator("query", mode="before")
    @classmethod
    def clean_query(cls, value):
        return value.strip() if isinstance(value, str) else value


class CollectionTools(ToolRegistry):
    def __init__(self, store):
        service = SupplementaryCollection(store)
        capabilities = service.capabilities()
        if not capabilities or store.limits.get("max_collection_calls", 3) == 0:
            super().__init__(())
            return
        source_ids = tuple(capability.source_id for capability in capabilities)
        arguments = create_model("AvailableCollectArgs", __base__=CollectArgs,
            source_ids=(list[Literal[source_ids]], Field(min_length=1, max_length=3,
                description="选择任务已启用且已授权的来源；不能填写其他来源、URL 或命令。")))
        catalog_description = "；".join(f"{item.source_id}（{item.name}，" +
            ("平台搜索" if item.supports_search else "刷新后关键词匹配") + "）" for item in capabilities)
        async def unavailable(args):
            raise ValueError("采集工具需要服务器生成的执行上下文")
        async def catalog(args):
            return await service.live_catalog()
        if store.snapshot.get("collection_tool_protocol") == "search_refresh_v2":
            tools = [Tool(name="list_collection_sources", description="查看当前允许来源及 operation：refresh 拉取列表，search 原生搜索；不是库内已观察来源统计。",
                          arguments=CatalogArgs, execute=catalog)]
            for operation, name, base, execute, description in (
                ("refresh", "refresh_sources", RefreshArgs, service.refresh,
                 "获取指定 RSS、热榜或固定来源的资讯列表。keyword 可选，用于说明关注内容，不作为整句字面过滤；由你阅读标题和摘要判断相关性。这不是搜索接口。返回资讯 ID、标题、URL、可用内容片段和来源状态；时间、排名及正文可能缺失。"),
                ("search", "search_sources", SearchSourceArgs, service.search,
                 "在指定平台内按 query 搜索，使用已授权的 OpenCLI 适配器与执行环境。返回资讯 ID、标题、URL、实际可读内容片段、来源及统计。平台命中不会再按完整 query 做字面过滤；正文、评论和登录内容的可读范围取决于适配器与授权，不代表平台全部讨论。"),
            ):
                available = [item for item in capabilities if item.operation == operation]
                if not available:
                    continue
                ids = tuple(item.source_id for item in available)
                arguments = create_model(f"Available{base.__name__}", __base__=base,
                    source_ids=(list[Literal[ids]], Field(min_length=1, max_length=3,
                        description="选择本工具列出的 1～3 个已启用且已授权来源 ID；不可填写 URL 或命令。")))
                tools.append(Tool(name=name, arguments=arguments, execute=unavailable, execute_with_context=execute,
                    timeout_seconds=store.limits.get("collection_timeout", 120), description=description +
                    f" 每次合计最多交付 {store.limits.get('candidate_batch_size', 20)} 条候选，有已取得正文时一起返回片段；其余已采候选可用 search_news 按关键词检索。结果为待引用候选，最终引用后入库。可选来源：" + "；".join(f"{item.source_id}（{item.name}）" for item in available)))
            super().__init__(tools)
            return
        # 已持久化任务继续使用原调用协议，避免工具名称及规范化参数改变使检查点无法恢复。
        super().__init__((
            Tool(name="list_collection_sources", description="查看本任务允许补采的来源及是否支持关键词搜索；与已采集来源列表不同。",
                 arguments=CatalogArgs, execute=catalog),
            Tool(name="collect_news", description="发现证据缺口时，从允许来源补采，返回可引用资讯；最终引用才正式入库。不是全网搜索。相同参数复用本任务已保存结果；执行前核对当前授权。可选来源：" + catalog_description,
                 arguments=arguments, execute=unavailable, execute_with_context=service.collect,
                 timeout_seconds=store.limits.get("collection_timeout", 120)),
        ))
