"""把现有采集器接入分析循环，只允许使用任务快照中的服务器来源。"""
from typing import Literal

from pydantic import Field, create_model, field_validator

from src.agent.models import StrictModel
from src.agent.tools import Tool, ToolRegistry
from src.service.collection_service import SupplementaryCollection


class CollectArgs(StrictModel):
    source_ids: list[str] = Field(min_length=1, max_length=3)
    query: str = Field(min_length=1, max_length=200)
    limit: int = Field(default=10, ge=1, le=20)


class CatalogArgs(StrictModel):
    pass


class RefreshArgs(StrictModel):
    source_ids: list[str] = Field(min_length=1, max_length=3)
    keyword: str | None = Field(default=None, min_length=1, max_length=200,
        description="可选：拉取后对标题、摘要及正文做子串过滤；null 表示直接获取最新列表。")
    limit: int = Field(default=10, ge=1, le=20)

    @field_validator("keyword", mode="before")
    @classmethod
    def clean_keyword(cls, value):
        return value.strip() or None if isinstance(value, str) else value


class SearchSourceArgs(StrictModel):
    source_ids: list[str] = Field(min_length=1, max_length=3)
    query: str = Field(min_length=1, max_length=200, description="传给来源原生搜索接口的查询词。")
    limit: int = Field(default=10, ge=1, le=20)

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
            return service.catalog()
        if store.snapshot.get("collection_tool_protocol") == "search_refresh_v2":
            tools = [Tool(name="list_collection_sources", description="查看当前允许来源及 operation：refresh 拉取列表，search 原生搜索；不是库内已观察来源统计。",
                          arguments=CatalogArgs, execute=catalog)]
            for operation, name, base, execute, description in (
                ("refresh", "refresh_sources", RefreshArgs, service.refresh,
                 "按 source_ids 拉取 RSS/Atom/JSON Feed、NewsNow 热榜或 OpenCLI 固定列表，不需要 query。keyword 可选，仅用于拉取后标题/摘要/正文子串过滤，null 表示不过滤；limit 为每来源条数。返回资讯 ID、标题、URL、内容片段、来源、可用时间/排名、来源状态及过滤前后统计，内容可能截断。"),
                ("search", "search_sources", SearchSourceArgs, service.search,
                 "按 source_ids 调用已授权 OpenCLI 命令执行平台原生检索。query 必填，limit 为每来源条数。返回命令实际可读的资讯 ID、标题、URL、内容片段、来源及统计，不对命中做完整查询词二次过滤。评论、全文和登录内容是否可读取决于命令及授权；不能保证平台全部讨论覆盖，少量结果不代表平台整体观点。"),
            ):
                available = [item for item in capabilities if item.operation == operation]
                if not available:
                    continue
                ids = tuple(item.source_id for item in available)
                arguments = create_model(f"Available{base.__name__}", __base__=base,
                    source_ids=(list[Literal[ids]], Field(min_length=1, max_length=3,
                        description="仅可选择此工具列出的已启用且已授权来源。")))
                tools.append(Tool(name=name, arguments=arguments, execute=unavailable, execute_with_context=execute,
                    timeout_seconds=store.limits.get("collection_timeout", 120), description=description +
                    " 结果为待引用候选，最终引用后入库。可选来源：" + "；".join(f"{item.source_id}（{item.name}）" for item in available)))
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
