"""AI 调用入口。读取模型和连接配置，发起请求，处理超时与重试，校验结构化响应。"""
import asyncio
import contextlib
import copy
import json
import tempfile
from pathlib import Path
from typing import Literal, Protocol
from urllib.parse import urlsplit
import httpx
from pydantic import BaseModel, ConfigDict, Field, HttpUrl, SecretStr, ValidationError, field_validator


class ServerAISettings(BaseModel):
    """服务器默认选择与公共调用参数；端点在模型目录，Key 在用户数据库。"""
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    provider: str = Field(default="deepseek", pattern=r"^[a-z][a-z0-9_-]{0,63}$")
    models: list[str] = Field(default_factory=list)
    timeout: float = Field(default=120, gt=0, le=600)
    max_tokens: int = Field(default=4096, ge=256, le=16384)
    format_retries: int = Field(default=1, ge=0, le=3)
    codex_command: str = "codex"

    @field_validator("models")
    @classmethod
    def clean_models(cls, values):
        models = [value.strip() for value in values]
        if any(not model for model in models):
            raise ValueError("模型名称不能为空")
        return list(dict.fromkeys(models))


class AISettings(ServerAISettings):
    """仅执行期使用的连接对象；不从环境变量或全局文件读取个人凭据。"""
    interface_protocol: Literal["legacy_v1", "unified_v1"] = "legacy_v1"
    targets: list[dict] = Field(default_factory=list)
    url: HttpUrl | None = None
    api_key: SecretStr = Field(default=SecretStr(""), repr=False)


class ProviderConnection(BaseModel):
    """已按归属和用途解析的运行时连接，不提供环境变量读取能力。"""
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    url: HttpUrl
    api_key: SecretStr = Field(repr=False)


class StructuredClient(Protocol):
    async def complete(self, payload: dict, output: type[BaseModel], *, check=None) -> BaseModel: ...

class AIError(ValueError):
    def __init__(self, reason: str, attempts: int = 1):
        super().__init__(reason)
        self.attempts = attempts

def strict_schema(output, *, deepseek=False):
    schema = copy.deepcopy(output.model_json_schema())
    definitions = schema.pop("$defs", {})
    def visit(node):
        if isinstance(node, list):
            return [visit(x) for x in node]
        if not isinstance(node, dict):
            return node
        if "$ref" in node:
            return visit(copy.deepcopy(definitions[node["$ref"].rsplit("/", 1)[1]]))
        # properties 是字段名映射，不能把名为 title/default 的业务字段当成 Schema 元数据删除。
        result = {k: ({name: visit(value) for name, value in v.items()} if k == "properties" else visit(v))
                  for k, v in node.items() if k not in ("title", "default")}
        if "const" in result:
            result["enum"] = [result.pop("const")]
        if result.get("type") == "object":
            result["additionalProperties"] = False
            result["required"] = list(result.get("properties", {}))
        if deepseek:
            for key in ("minLength", "maxLength", "minItems", "maxItems"):
                result.pop(key, None)
        return result
    return visit(schema)

from src.llm.models import LLMResponse


class ModelReply(LLMResponse):
    """保留现有调用名，字段完全复用统一响应模型。"""
    model_config = ConfigDict(extra="forbid", strict=True, validate_assignment=True, hide_input_in_errors=True)


class AIClient:
    def __init__(self, settings: AISettings, *, prompt, transport=None, credential_loader=None):
        self.settings = settings
        self.transport = transport
        self.credential_loader = credential_loader
        self.prompt = prompt

    async def complete(self, payload, output, *, check=None):
        attempts = 0
        last_reason = "未配置可用模型"
        models = self.settings.models or ([None] if self.settings.provider == "codex" else [])
        for model in models:
            for repair in range(self.settings.format_retries + 1):
                request = payload if not repair else {
                    "original_request": payload,
                    "validation_errors": ["结果须符合 schema，并完整对应原始输入"],
                }
                format_error = False
                for network_attempt in range(3):
                    attempts += 1
                    try:
                        raw = await self._call(request, output, model)
                        result = output.model_validate_json(raw, strict=True)
                        if check is not None:
                            check(result)
                        return result
                    except AIError as exc:
                        last_reason = str(exc)
                        break
                    except (ValidationError, ValueError, KeyError, IndexError, TypeError, AttributeError):
                        last_reason = "结构化结果未通过完整性或业务校验"
                        format_error = True
                        break
                    except (httpx.HTTPError, OSError, TimeoutError) as exc:
                        if isinstance(exc, httpx.HTTPStatusError):
                            last_reason = f"模型接口返回 HTTP {exc.response.status_code}"
                        else:
                            last_reason = f"模型调用失败（{type(exc).__name__}）"
                        retryable = isinstance(exc, (httpx.TransportError, TimeoutError)) or (
                            isinstance(exc, httpx.HTTPStatusError)
                            and (exc.response.status_code == 429 or exc.response.status_code >= 500)
                        )
                        if retryable and network_attempt < 2:
                            await asyncio.sleep(2 ** network_attempt)
                            continue
                        break
                if not format_error:
                    break
        raise AIError(last_reason, attempts)

    async def _call(self, payload, output, model):
        return (await self.call_once(payload, output, model)).content

    async def call_once(self, payload, output, model=None, *, system_prompt=None):
        """只向模型服务发起一次请求；重试、执行记录和预算由 Agent 循环管理。"""
        if self.settings.interface_protocol == "unified_v1":
            from config.llm_settings import load_llm_settings
            from src.llm.adapters import UnifiedLLMClient
            from src.llm.models import LLMMessage, LLMRequest
            selected = model or self.settings.models[0]
            target = next((t for t in self.settings.targets
                           if t["provider"] == self.settings.provider and t["model"] == selected), None)
            if target is None:
                raise AIError("模型不在任务快照范围")
            profile = load_llm_settings().resolve(target)
            request = LLMRequest(model=selected, messages=[
                LLMMessage(role="system", content=self.prompt if system_prompt is None else system_prompt),
                LLMMessage(role="user", content=json.dumps(payload, ensure_ascii=False))],
                max_output_tokens=self.settings.max_tokens,
                response_schema=strict_schema(output))
            key = await self.credential_loader() if self.credential_loader is not None else self.settings.api_key
            reply = await UnifiedLLMClient(self.settings.provider, profile, key,
                timeout=self.settings.timeout, transport=self.transport).call_once(request)
            return ModelReply(**reply.model_dump())
        if self.settings.provider == "codex":
            return ModelReply(content=await self._codex(payload, output, model, system_prompt=system_prompt), model=model)
        if self.settings.provider not in ("deepseek", "zhipu"):
            raise AIError("此服务商需要统一模型协议")
        if self.settings.url is None:
            raise AIError("未配置模型请求地址")
        deepseek = self.settings.provider == "deepseek"
        if deepseek and "/beta/" not in urlsplit(str(self.settings.url)).path:
            raise AIError("DeepSeek 严格输出需要 beta 请求地址，不会降级为普通 JSON")
        body = {
            "model": model,
            "messages": [
                {"role": "system", "content": self.prompt if system_prompt is None else system_prompt},
                {"role": "user", "content": json.dumps(payload, ensure_ascii=False)},
            ],
            "max_tokens": self.settings.max_tokens,
        }
        schema = strict_schema(output, deepseek=deepseek)
        if deepseek:
            body.update({
                "thinking": {"type": "disabled"},  # DeepSeek 在指定工具调用时要求关闭思考模式。
                "tools": [{"type": "function", "function": {
                    "name": "submit_result", "description": "提交结构化结果",
                    "strict": True, "parameters": schema,
                }}],
                "tool_choice": {"type": "function", "function": {"name": "submit_result"}},
                "parallel_tool_calls": False,
            })
        else:
            body["response_format"] = {"type": "json_schema", "json_schema": {
                "name": "screening_result", "strict": True, "schema": schema,
            }}
        async with httpx.AsyncClient(timeout=self.settings.timeout, transport=self.transport,
                                     follow_redirects=False) as client:
            response = await client.post(str(self.settings.url), json=body, headers={
                "Authorization": f"Bearer {self.settings.api_key.get_secret_value()}",
            })
            response.raise_for_status()
            data = response.json()
            choice = data["choices"][0]
            if choice.get("finish_reason") not in ("stop", "tool_calls"):
                raise ValueError("输出被截断或未正常完成")
            message = choice["message"]
            if deepseek:
                calls = message["tool_calls"]
                if len(calls) != 1 or calls[0]["function"]["name"] != "submit_result":
                    raise ValueError("未提交唯一的结构化结果")
                return ModelReply(content=calls[0]["function"]["arguments"], usage=data.get("usage") or {},
                                  model=data.get("model", model))
            if message.get("refusal"):
                raise ValueError("模型拒绝处理")
            return ModelReply(content=message["content"], usage=data.get("usage") or {}, model=data.get("model", model))

    async def _codex(self, payload, output, model, *, system_prompt=None):
        with tempfile.TemporaryDirectory(prefix="interetread-ai-") as directory:
            schema_path = Path(directory) / "schema.json"
            output_path = Path(directory) / "result.json"
            schema_path.write_text(json.dumps(strict_schema(output)), encoding="utf-8")
            args = [self.settings.codex_command, "exec", "--skip-git-repo-check", "--ephemeral",
                    "--sandbox", "read-only", "--output-schema", str(schema_path),
                    "--output-last-message", str(output_path)]
            if model:
                args.extend(("--model", model))
            args.append("-")
            process = await asyncio.create_subprocess_exec(
                *args, cwd=directory, stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
            try:
                async with asyncio.timeout(self.settings.timeout):
                    prompt = self.prompt if system_prompt is None else system_prompt
                    await process.communicate((prompt + "\n" + json.dumps(payload, ensure_ascii=False)).encode())
                    if process.returncode != 0 or not output_path.is_file():
                        raise AIError("Codex 结构化模型调用失败")
                    if output_path.stat().st_size > 1_000_000:
                        raise AIError("Codex 结果超过大小限制")
                    return output_path.read_text(encoding="utf-8")
            finally:
                if process.returncode is None:
                    with contextlib.suppress(ProcessLookupError):
                        process.kill()
                    await process.communicate()
