"""按注册顺序执行异步扩展；策略失败时阻止执行，观察钩子的异常独立处理。"""
import asyncio
from typing import Awaitable, Callable, Literal, get_args
from uuid import UUID, uuid5

from pydantic import BaseModel, ConfigDict, Field


HookName = Literal["agent_start", "agent_end", "turn_start", "turn_end", "before_model", "after_model",
                   "before_tool", "after_tool", "before_finish", "on_error"]
POLICY_HOOKS = frozenset(("before_model", "before_tool", "before_finish"))


class HookData(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True,
                              revalidate_instances="always", hide_input_in_errors=True)


class HookContext(HookData):
    run_id: UUID
    analysis_session_id: UUID
    execution_version: int = Field(ge=1)
    turn_id: UUID | None = None
    model_call_id: UUID | None = None
    tool_call_id: UUID | None = None
    attempt: int = Field(default=0, ge=0)


class HookEvent(HookData):
    name: HookName
    context: HookContext
    data: dict = Field(default_factory=dict)
    key: str = ""

    @property
    def event_id(self):
        ctx = self.context
        entity = ctx.tool_call_id or ctx.model_call_id or ctx.turn_id or ctx.execution_version
        return uuid5(ctx.analysis_session_id, f"hook:{self.name}:{entity}:{ctx.attempt}:{self.key}")


class HookDecision(HookData):
    allowed: bool = True
    reason: str = Field(default="", max_length=1000)


class HookIssue(HookData):
    event: HookName
    handler: str
    error_type: str
    reason: str = Field(default="", max_length=1000)


class HookError(RuntimeError):
    def __init__(self, issue):
        self.issue = issue
        # 处理函数的异常消息可能包含敏感信息，因此只暴露结构化错误元数据。
        super().__init__(f"{issue.event}: {issue.error_type}")


class HookBlocked(HookError):
    pass


class HookFailed(HookError):
    pass


HookHandler = Callable[[HookEvent], Awaitable[HookDecision | None]]


class HookRegistry:
    def __init__(self, *, timeout: float = 5):
        if not 0 < timeout <= 60:
            raise ValueError("Hook timeout must be between 0 and 60 seconds")
        self.timeout = timeout
        self._handlers: dict[str, list[tuple[str, HookHandler]]] = {}

    def on(self, event: HookName, handler: HookHandler | None = None, *, name: str | None = None):
        """直接注册异步处理函数，或使用 @hooks.on('before_tool') 装饰器注册。"""
        if event not in get_args(HookName):
            raise ValueError("Unknown hook event")
        if handler is None:
            return lambda callback: self.on(event, callback, name=name)
        if not callable(handler):
            raise TypeError("Hook handlers must be async callables")
        label = name or getattr(handler, "__qualname__", type(handler).__name__)
        self._handlers.setdefault(event, []).append((label, handler))
        return handler

    def has_handlers(self, event: HookName):
        return bool(self._handlers.get(event))

    async def emit(self, event: HookEvent, *, check_active=None, propagate=()):
        """每个回调获取独立的数据副本，并在回调等待前后检查任务控制状态。"""
        event = HookEvent.model_validate(event)
        issues = []
        for label, callback in tuple(self._handlers.get(event.name, ())):
            if check_active is not None:
                await check_active()
            decision, issue = None, None
            try:
                async with asyncio.timeout(self.timeout):
                    decision = await callback(event.model_copy(deep=True))
                if decision is not None and (event.name not in POLICY_HOOKS or not isinstance(decision, HookDecision)):
                    raise TypeError("Only policy hooks may return HookDecision")
                if decision is not None:
                    decision = HookDecision.model_validate(decision)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if isinstance(exc, propagate):
                    raise
                issue = HookIssue(event=event.name, handler=label, error_type=type(exc).__name__)
            if check_active is not None:
                await check_active()
            if issue is not None:
                if event.name in POLICY_HOOKS:
                    raise HookFailed(issue) from None
                issues.append(issue)
            elif decision is not None and not decision.allowed:
                raise HookBlocked(HookIssue(event=event.name, handler=label, error_type="HookBlocked", reason=decision.reason))
        return issues
