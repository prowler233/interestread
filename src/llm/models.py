"""统一的文本结构化输入与输出，不隐式启用联网、流式或多模态。"""
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field, model_validator


class LLMMessage(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)
    role: Literal["system", "user", "assistant"]
    content: str


class LLMRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)
    model: str = Field(min_length=1)
    messages: list[LLMMessage] = Field(min_length=1)
    max_output_tokens: int = Field(default=4096, ge=1)
    response_schema: dict

    @model_validator(mode="after")
    def check(self):
        if not any(m.role == "user" for m in self.messages):
            raise ValueError("至少需要一条用户消息")
        seen_dialog = False
        for message in self.messages:
            if message.role == "system" and seen_dialog:
                raise ValueError("统一协议要求系统消息位于对话开头")
            seen_dialog = seen_dialog or message.role != "system"
        return self


class LLMResponse(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)
    content: str
    # 与既有 Runtime 一致；缺失用量不伪造为零。
    usage: dict = Field(default_factory=dict)
    model: str | None = None
    provider: str | None = None
    finish_reason: str | None = None
    request_id: str | None = None
