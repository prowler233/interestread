"""将相关性取舍作为业务工具暴露，不修改通用 Agent 行动协议。"""
from typing import Literal
from uuid import UUID

from pydantic import Field, field_validator

from src.analysis.agent.models import StrictModel
from src.analysis.agent.tools import Tool, ToolRegistry
from src.analysis.screening import ScreeningService, enabled


class ScreeningDecision(StrictModel):
    news_item_id: UUID = Field(description="当前会话已交付候选的资讯 ID。")
    status: Literal["keep", "skip", "defer"] = Field(description="keep 相关保留；skip 不相关跳过；defer 暂不能确定。")
    reason: str = Field(min_length=1, max_length=300, description="简述与调查问题是否相关，不填写事件分析结论。")

    @field_validator("reason")
    @classmethod
    def nonempty_reason(cls, value):
        if not value.strip():
            raise ValueError("筛选理由不能为空白")
        return value.strip()


class ScreenArgs(StrictModel):
    decisions: list[ScreeningDecision] = Field(min_length=1, max_length=60,
        description="批量提交候选相关性；每个 ID 一次，可后续修改保留/跳过/待定。")


class ScreeningListArgs(StrictModel):
    status: Literal["pending", "keep", "skip", "defer", "all"] = Field(default="pending",
        description="pending 为程序登记的未筛项，其他值对应已记录取舍，all 查看全部。")
    limit: int = Field(default=20, ge=1, le=60, description="每页条数，还受本任务 candidate_batch_size 上限约束。")
    offset: int = Field(default=0, ge=0, le=10000, description="跳过条数，下一页按返回的 limit 增加。")


class ScreeningTools(ToolRegistry):
    def __init__(self, store):
        if not enabled(store.snapshot):
            super().__init__(())
            return
        service = ScreeningService(store)
        async def unavailable(args):
            raise ValueError("筛选记录需要服务器生成的执行上下文")
        super().__init__((
            Tool(name="screen_news", arguments=ScreenArgs, execute=unavailable, execute_with_context=service.screen,
                 cache_scope=service.request_scope,
                 description="批量记录已交付候选与调查问题的相关性：保留、跳过或待定。只保存取舍与简短理由，不生成事件结论、不联网。可修改既有取舍，未知或其他用户的资讯 ID 会被拒绝。"),
            Tool(name="list_screening", arguments=ScreeningListArgs, execute=service.list, cache_scope=service.revision,
                 description="分页查看本次调查候选的未筛/保留/跳过/待定状态及已交付内容，返回各状态数量。用于继续筛选或恢复后回查，不重新采集。")))
