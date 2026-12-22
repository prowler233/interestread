"""业务统计与组件目录；不运行模型代码、表达式或脚本。"""
from typing import Literal
from uuid import UUID

from pydantic import Field

from src.analysis.agent.models import StrictModel
from src.analysis.agent.tools import Tool, ToolRegistry
from src.reports.visualization import COMPONENTS
from src.analysis.statistics import PROTOCOL, StatisticsService


class StatisticsArgs(StrictModel):
    news_item_ids: list[UUID] = Field(min_length=1, max_length=60,
        description="本次已交付且 keep 的资讯 ID，明确统计样本范围，最多 60 篇。")
    group_by: Literal["total", "source", "channel", "published_day"] = Field(default="source",
        description="total 总数；source 来源；channel 获取渠道；published_day 已知发布时间按 UTC+08:00 自然日，未知单列。")


class CatalogArgs(StrictModel):
    pass


class StatisticsTools(ToolRegistry):
    def __init__(self, store):
        if store.snapshot.get("presentation_protocol") != PROTOCOL:
            super().__init__(())
            return
        service = StatisticsService(store)

        async def catalog(args):
            return {"components": COMPONENTS, "protocol": PROTOCOL,
                    "limits": "只展示工具实际计算的数据；无有意义数据时 visualizations=[]。不接受自定义 HTML、脚本或数值。"}

        super().__init__((
            Tool(name="analyze_evidence", arguments=StatisticsArgs, execute=service.statistics,
                 cache_scope=service.revision,
                 description="统计本次已保留资讯的数量及来源、渠道或发布时间分布，不联网。返回 dataset_id、分组数量、依据 ID、样本量、单位和范围；按资讯 ID 去重，不代表独立证据数、全网热度或民意。未知日期不补造，分组最多 31。"),
            Tool(name="list_visual_components", arguments=CatalogArgs, execute=catalog,
                 description="列出可组合的可视化组件及适用数据维度、行数限制。最终 visualizations 只提交 component、dataset_id、title 和 finding_indices，不提交数值。")))
