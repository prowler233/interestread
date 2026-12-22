"""服务端模型目录及协议声明；个人凭据另行存储。"""
import hashlib
import json
import re
from pathlib import Path
from typing import Literal
import yaml
from src.news.search_adapters import SearchProvider, ADAPTERS
from pydantic import BaseModel, ConfigDict, Field, HttpUrl, model_validator

ROOT = Path(__file__).resolve().parents[2] / "config"


class ProviderSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    enabled: bool = True
    protocol: Literal["openai_chat", "openai_responses", "anthropic", "gemini", "cohere"] = "openai_chat"
    endpoint: HttpUrl
    models: list[str] = Field(default_factory=list)
    output_mode: Literal["json_schema", "tool", "json_object", "prompt_json"] = "json_object"
    token_parameter: Literal["max_tokens", "max_completion_tokens"] = "max_tokens"
    auth_header: Literal["Authorization", "api-key"] = "Authorization"
    api_version: str = "2023-06-01"
    strict_tools: bool = False
    schema_omit_keywords: list[Literal["minLength", "maxLength", "minItems", "maxItems", "pattern", "format",
                                     "minimum", "maximum", "minProperties", "maxProperties"]] = Field(default_factory=list)
    extra_body: dict = Field(default_factory=dict)

    @model_validator(mode="after")
    def check(self):
        u = self.endpoint
        if u.scheme != "https" or u.username or u.password or u.query or u.fragment:
            raise ValueError("模型端点必须为不含凭据、查询参数及片段的 HTTPS 地址")
        if any(not m.strip() or m != m.strip() for m in self.models) or len(set(self.models)) != len(self.models):
            raise ValueError("模型名称不能重复、为空或含首尾空白")
        modes = {"openai_chat": {"json_schema", "tool", "json_object", "prompt_json"},
                 "openai_responses": {"json_schema"}, "anthropic": {"tool", "json_schema"}, "gemini": {"json_schema"}, "cohere": {"json_schema"}}
        if self.output_mode not in modes[self.protocol]:
            raise ValueError("输出模式与协议不兼容")
        reserved = {"model", "messages", "input", "contents", "system", "systemInstruction", "stream", "tools",
                    "tool_choice", "parallel_tool_calls", "response_format", "text", "output_config", "generationConfig",
                    "max_tokens", "max_completion_tokens", "max_output_tokens"}
        def secret(v):
            if isinstance(v, dict):
                return any(any(s in k.lower() for s in ("key", "secret", "password", "authorization")) or secret(x)
                           for k, x in v.items())
            return isinstance(v, list) and any(secret(x) for x in v)
        if reserved & self.extra_body.keys() or secret(self.extra_body):
            raise ValueError("扩展参数不能包含凭据或覆盖统一协议字段")
        return self

    def fingerprint(self):
        value = self.model_dump(mode="json", exclude={"enabled", "models"})
        return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


class SearchSettings(BaseModel):
    """搜索独立于分析；按服务商适配搜索协议。"""
    model_config = ConfigDict(extra="forbid")
    provider: SearchProvider = "deepseek"
    enabled: bool = True
    providers: list[SearchProvider] = Field(default_factory=lambda: list(ADAPTERS))

    @model_validator(mode="after")
    def valid_search_providers(self):
        if len(self.providers) != len(set(self.providers)):
            raise ValueError("搜索服务商不能重复")
        if self.enabled and self.provider not in self.providers:
            raise ValueError("默认搜索服务商必须在启用列表中")
        return self

    def supports(self, provider):
        return self.enabled and provider in self.providers


class LLMSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    providers: dict[str, ProviderSettings]
    search: SearchSettings = Field(default_factory=SearchSettings)

    @model_validator(mode="after")
    def check(self):
        if any(not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", p) for p in self.providers):
            raise ValueError("服务商 ID 格式无效")
        return self

    def target(self, provider, model):
        p = self.providers.get(provider)
        if p is None or not p.enabled or model not in p.models:
            raise ValueError("模型未在服务器目录启用")
        return {"provider": provider, "model": model, "fingerprint": p.fingerprint()}

    def resolve(self, target):
        if self.target(target["provider"], target["model"]) != target:
            raise ValueError("模型端点或协议已改变，请新建任务")
        return self.providers[target["provider"]]


def load_llm_settings(path=None):
    path = Path(path) if path is not None else ROOT / "llm.yaml"
    if path == ROOT / "llm.yaml" and not path.exists():
        path = ROOT / "llm.example.yaml"
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError:
        raise ValueError("模型目录 YAML 格式无效") from None
    return LLMSettings.model_validate(raw)
