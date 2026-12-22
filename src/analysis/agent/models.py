"""经过校验的模型行动，以及带有来源证据的分析结果。"""
from typing import Annotated, Any, Literal
from uuid import UUID
from pydantic import BaseModel, ConfigDict, Field, model_validator
from src.reports.visualization import Visualization


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ToolCall(StrictModel):
    name: str = Field(min_length=1, max_length=80)
    # 核心协议只承载参数；各工具的 Pydantic 模型负责具体字段校验。
    arguments: dict[str, Any] = Field(default_factory=dict)


class Citation(StrictModel):
    news_item_id: UUID
    quote: str = Field(min_length=1, max_length=1000)


class Finding(StrictModel):
    text: str = Field(min_length=1, max_length=2000)
    citations: list[Citation] = Field(min_length=1, max_length=10)


class Heading(StrictModel):
    topic: str = Field(min_length=1,max_length=80)
    subtitle: str = Field(min_length=1,max_length=100)


class Analysis(StrictModel):
    title: str | None = Field(default=None,max_length=120)
    headings: list[Heading] = Field(default_factory=list,max_length=30)
    summary: str = Field(min_length=1, max_length=4000)
    findings: list[Finding] = Field(default_factory=list, max_length=30)
    limitations: list[str] = Field(default_factory=list, max_length=20)
    visualizations: list[Visualization] = Field(default_factory=list, max_length=8)


class PlanItem(StrictModel):
    id: str = Field(min_length=1, max_length=80)
    description: str = Field(min_length=1, max_length=300)
    status: Literal["pending", "in_progress", "completed", "blocked"] = "pending"


class CompletionIssue(ValueError):
    """最终分析尚未满足已声明的调查计划或限制说明。"""


class TaskSpec(StrictModel):
    id: str = Field(min_length=1, max_length=80)
    description: str = Field(min_length=1, max_length=500)
    depends_on: list[str] = Field(default_factory=list, max_length=20)
    completion_conditions: list[Annotated[str, Field(min_length=1, max_length=500)]] = Field(min_length=1, max_length=10)


class PlanProposal(StrictModel):
    reason: str = Field(min_length=1, max_length=1000)
    tasks: list[TaskSpec] = Field(min_length=1, max_length=20)


class TaskResult(StrictModel):
    task_id: str
    analysis: Analysis
    blocked_reason: str | None = Field(default=None, max_length=1000)


class ConditionReview(StrictModel):
    condition_index: int = Field(ge=0)
    satisfied: bool
    explanation: str = Field(min_length=1, max_length=1000)
    citations: list[Citation] = Field(default_factory=list, max_length=10)


class Reflection(StrictModel):
    task_id: str
    checks: list[ConditionReview] = Field(min_length=1, max_length=10)


class AgentAction(StrictModel):
    message: str = Field(default="", max_length=1000, description="简短行动说明，不要求输出内部思维过程")
    open_questions: list[Annotated[str, Field(min_length=1, max_length=300)]] = Field(default_factory=list, max_length=10,
        description="仍待核实的问题；这是调查计划，不是已经证实的事实")
    plan: list[PlanItem] | None = Field(default=None, max_length=20,
        description="调查步骤的完整当前状态；null 表示保留上轮计划")
    tool_calls: list[ToolCall] = Field(default_factory=list, max_length=4)
    final: Analysis | None = None
    proposal: PlanProposal | None = None
    task_result: TaskResult | None = None
    reflection: Reflection | None = None
    replan_reason: str | None = Field(default=None, min_length=1, max_length=1000)

    @model_validator(mode="after")
    def one_action(self):
        if sum((bool(self.tool_calls), self.final is not None, self.proposal is not None,
                self.task_result is not None, self.reflection is not None, self.replan_reason is not None)) != 1:
            raise ValueError("每轮必须且只能选择一种行动")
        if self.final and not self.final.findings and not self.final.limitations:
            raise ValueError("没有结论证据时必须说明限制")
        if self.plan is not None and (len({item.id for item in self.plan}) != len(self.plan)
                or sum(item.status == "in_progress" for item in self.plan) > 1):
            raise ValueError("计划 ID 不能重复，且最多一个步骤正在进行")
        return self


class AnalysisResult(BaseModel):
    run_id: UUID
    analysis_session_id: UUID | None
    status: Literal["success", "partial", "failed", "cancelled"]
    analysis: Analysis | None
    sources: list[dict] = Field(default_factory=list)
    termination_reason: str | None
    termination_error: dict | None = None
    usage: dict = Field(default_factory=dict)
    presentation: dict | None = None


class ToolClaim(StrictModel):
    """领取工具后的决定；执行令牌只由服务器生成，不交由模型指定。"""
    state: Literal["execute", "cached", "completed", "exhausted"]
    idempotency_key: str
    attempts: int = Field(ge=0)
    attempt_id: UUID | None = None
    result: dict[str, Any] | None = None


class ToolExecutionContext(StrictModel):
    idempotency_key: str
    tool_call_id: UUID


class ToolCallBusy(RuntimeError):
    """同一逻辑工具操作正在执行，等待其提交后再读取结果。"""


class ToolCallConflict(RuntimeError):
    """同一调用标识的内容或已提交结果发生冲突。"""


class ToolVersionMismatch(RuntimeError):
    """恢复的调用与当前服务器注册的工具版本不同。"""


class AgentLimit(RuntimeError):
    pass


class ModelAttemptsExhausted(RuntimeError):
    """已完成有限重试，保存可查询的停止原因，允许修复服务后按原预算恢复。"""
