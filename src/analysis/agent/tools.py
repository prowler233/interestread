"""通用工具定义、工具注册和参数校验。"""
from typing import Any, Awaitable, Callable, Iterable, Literal, Union

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, create_model

from src.analysis.agent.models import AgentAction, StrictModel


class Tool(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, validate_assignment=True)

    name: str
    version: str = Field(default="1", min_length=1, max_length=80)
    description: str
    arguments: type[BaseModel]
    execute: Callable[[BaseModel], Awaitable[dict]]
    execute_with_context: Callable | None = None
    timeout_seconds: float | None = Field(default=None, gt=0, le=600)
    cache_scope: Callable | None = None
    on_truncate: Callable[[dict, dict], None] | None = None


class ToolRegistry:
    def __init__(self, tools: Iterable[Tool]):
        self.tools = {}
        for tool in tools:
            if not tool.name or len(tool.name) > 80 or tool.name in self.tools:
                raise ValueError("工具名称须非空、长度不超过 80，且不能重复")
            self.tools[tool.name] = tool

    def action_model(self):
        """由注册工具生成严格输出结构，新增业务参数无需修改 Agent 核心。"""
        calls = tuple(create_model(f"RegisteredToolCall{index}", __base__=StrictModel,
            name=(Literal[tool.name], ...), arguments=(tool.arguments, ...))
            for index, tool in enumerate(self.tools.values()))
        if not calls:
            raise ValueError("Agent 至少需要注册一个工具")
        call_type = calls[0] if len(calls) == 1 else Union[calls]
        return create_model("RegisteredAgentAction", __base__=AgentAction,
            tool_calls=(list[call_type], Field(default_factory=list, max_length=4)))

    def declarations(self):
        return [{"name": t.name, "version": t.version, "description": t.description,
                 "parameters": t.arguments.model_json_schema()}
                for t in self.tools.values()]

    def validate(self, name, arguments):
        if name not in self.tools:
            raise ValueError("工具不在允许列表中")
        return self.tools[name].arguments.model_validate(arguments)

    async def execute(self, name, arguments, *, context=None):
        tool = self.tools[name]
        result = (await tool.execute_with_context(arguments, context) if tool.execute_with_context
                  else await tool.execute(arguments))
        adapter = TypeAdapter(dict[str, Any])
        return adapter.dump_python(adapter.validate_python(result), mode="json")
