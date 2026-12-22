"""请求构建和响应解析成对适配；HTTP、预算及业务校验保持独立。"""
from abc import ABC, abstractmethod
import json
from urllib.parse import quote
import httpx
from src.llm.models import LLMRequest, LLMResponse


class StructuredSubmissionError(ValueError):
    """可安全反馈给模型的结构化提交约束。"""


def usage(raw, protocol):
    """归一化实际用量，缺失保持未知；计入缓存输入及推理输出。"""
    keys = {"anthropic": ("input_tokens", "output_tokens"), "openai_responses": ("input_tokens", "output_tokens"),
            "gemini": ("promptTokenCount", "candidatesTokenCount"), "cohere": ("input_tokens", "output_tokens")}
    first, second = keys.get(protocol, ("prompt_tokens", "completion_tokens"))
    result = {}
    for source, target in ((first, "prompt_tokens"), (second, "completion_tokens")):
        v = raw.get(source)
        if type(v) is int and v >= 0:
            result[target] = v
    extras = {"anthropic": ("prompt_tokens", ("cache_creation_input_tokens", "cache_read_input_tokens")),
              "gemini": ("completion_tokens", ("thoughtsTokenCount",))}
    if protocol in extras:
        target, fields = extras[protocol]
        if target in result:
            result[target] += sum(raw[f] for f in fields if type(raw.get(f)) is int and raw[f] >= 0)
    return result


def result(content, raw_usage, data, request, profile, provider, reason):
    if not isinstance(content, str) or not content.strip():
        raise ValueError("模型未返回非空结构化结果")
    return LLMResponse(content=content, usage=usage(raw_usage, profile.protocol),
        model=data.get("model", data.get("modelVersion", request.model)), provider=provider,
        finish_reason=reason, request_id=data.get("id", data.get("responseId")))


def schema_format(schema):
    return {"type": "json_schema", "name": "submit_result", "strict": True, "schema": schema}


class ProtocolAdapter(ABC):
    """每个适配器必须同时实现请求与响应，业务层只接触统一协议。"""
    def schema(self, request, profile):
        """按明确声明移除服务商不接受的约束，返回后仍由 Pydantic 完整复核。"""
        omitted = set(profile.schema_omit_keywords)
        def visit(value):
            if isinstance(value, dict):
                return {key: ({name: visit(schema) for name, schema in item.items()}
                              if key in ("properties", "$defs") else visit(item))
                        for key, item in value.items() if key not in omitted}
            if isinstance(value, list):
                return [visit(item) for item in value]
            return value
        return visit(request.response_schema)

    @abstractmethod
    def build_request(self, request, profile, api_key):
        """返回服务端端点、认证头和服务商请求体。"""

    @abstractmethod
    def parse_response(self, data, request, profile, provider):
        """将服务商包络校验并归一化为 LLMResponse。"""


class OpenAIChatAdapter(ProtocolAdapter):
    """适用于国内外声明兼容 Chat Completions 的模型部署。"""
    def build_request(self, r, p, key):
        messages = [m.model_dump() for m in r.messages]
        body = {"model": r.model, "messages": messages, p.token_parameter: r.max_output_tokens, "stream": False}
        if p.output_mode == "json_schema":
            fmt = schema_format(self.schema(r, p))
            body["response_format"] = {"type": fmt.pop("type"), "json_schema": fmt}
        elif p.output_mode == "tool":
            messages.insert(0, {"role": "system", "content": "每次回复必须且只能调用一次 submit_result。所有行动放在该调用的同一个 JSON 参数中；不要拆成多个 submit_result 调用。"})
            fn = {"name": "submit_result", "description": "一次性提交完整结构化结果，每次回复只调用一次", "parameters": self.schema(r, p)}
            if p.strict_tools:
                fn["strict"] = True
            body.update(tools=[{"type": "function", "function": fn}],
                        tool_choice={"type": "function", "function": {"name": "submit_result"}}, parallel_tool_calls=False)
        else:
            messages.insert(0, {"role": "system", "content": "仅输出符合以下 JSON Schema 的 JSON 对象：" +
                               json.dumps(self.schema(r, p), ensure_ascii=False)})
            if p.output_mode == "json_object":
                body["response_format"] = {"type": "json_object"}
        headers = {p.auth_header: ("Bearer " if p.auth_header == "Authorization" else "") + key}
        return str(p.endpoint), headers, {**body, **p.extra_body}

    def parse_response(self, data, request, profile, provider):
        choice, = data["choices"]
        reason, message = choice.get("finish_reason"), choice["message"]
        if message.get("refusal") or reason not in ("stop", "tool_calls"):
            raise ValueError("模型拒答、输出截断或未正常完成")
        if profile.output_mode == "tool":
            calls = message.get("tool_calls", [])
            # 部分兼容服务重复提交同一结果；仅合并完全相同的函数与 JSON 参数。
            unique = {}
            for item in calls:
                fn = item.get("function", {})
                try:
                    arguments = json.dumps(json.loads(fn.get("arguments", "")), sort_keys=True, ensure_ascii=False)
                except (ValueError, TypeError):
                    raise StructuredSubmissionError("submit_result 参数必须是完整、有效的 JSON 对象") from None
                unique[(fn.get("name"), arguments)] = item
            if len(unique) != 1:
                raise StructuredSubmissionError("上次回复提交了零个或多个结果。请只调用一次 submit_result，将全部行动合并到同一个符合 Schema 的参数对象中。")
            call, = unique.values()
            if call["function"]["name"] != "submit_result" or reason != "tool_calls":
                raise ValueError("未提交约定的唯一结构化结果")
            content = call["function"]["arguments"]
        else:
            if reason != "stop" or message.get("tool_calls"):
                raise ValueError("未返回约定的文本结果")
            content = message["content"]
        return result(content, data.get("usage") or {}, data, request, profile, provider, reason)


class OpenAIResponsesAdapter(ProtocolAdapter):
    def build_request(self, r, p, key):
        body = {"model": r.model, "input": [m.model_dump() for m in r.messages],
                "max_output_tokens": r.max_output_tokens, "text": {"format": schema_format(self.schema(r, p))},
                "store": False, "stream": False}
        headers = {p.auth_header: ("Bearer " if p.auth_header == "Authorization" else "") + key}
        return str(p.endpoint), headers, {**body, **p.extra_body}

    def parse_response(self, data, request, profile, provider):
        reason = data.get("status")
        if reason != "completed" or data.get("error") or data.get("incomplete_details"):
            raise ValueError("模型响应未完成")
        parts = []
        for item in data["output"]:
            if item.get("type") == "reasoning":
                continue
            if item.get("type") != "message":
                raise ValueError("未约定的输出类型")
            if item.get("status", "completed") != "completed":
                raise ValueError("模型消息未完成")
            for part in item["content"]:
                if part.get("type") != "output_text":
                    raise ValueError("模型拒答或返回非文本结果")
                parts.append(part["text"])
        return result("".join(parts), data.get("usage") or {}, data, request, profile, provider, reason)


class AnthropicAdapter(ProtocolAdapter):
    def build_request(self, r, p, key):
        body = {"model": r.model, "messages": [m.model_dump() for m in r.messages if m.role != "system"],
                "system": "\n\n".join(m.content for m in r.messages if m.role == "system"),
                "max_tokens": r.max_output_tokens, "stream": False}
        if p.output_mode == "json_schema":
            body["output_config"] = {"format": {"type": "json_schema", "schema": self.schema(r, p)}}
        else:
            tool = {"name": "submit_result", "description": "提交结构化结果", "input_schema": self.schema(r, p)}
            if p.strict_tools:
                tool["strict"] = True
            body.update(tools=[tool], tool_choice={"type": "tool", "name": "submit_result", "disable_parallel_tool_use": True})
        return str(p.endpoint), {"x-api-key": key, "anthropic-version": p.api_version}, {**body, **p.extra_body}

    def parse_response(self, data, request, profile, provider):
        reason = data.get("stop_reason")
        blocks = [b for b in data["content"] if b.get("type") not in ("thinking", "redacted_thinking")]
        if profile.output_mode == "tool":
            if reason != "tool_use" or any(b.get("type") not in ("text", "tool_use") for b in blocks):
                raise ValueError("模型未正常提交工具结果")
            call, = [b for b in blocks if b.get("type") == "tool_use"]
            if call["name"] != "submit_result" or not isinstance(call["input"], dict):
                raise ValueError("返回未约定的工具结果")
            content = json.dumps(call["input"], ensure_ascii=False)
        else:
            if reason != "end_turn" or any(b.get("type") != "text" for b in blocks):
                raise ValueError("模型拒答或输出未完成")
            content = "".join(b["text"] for b in blocks)
        return result(content, data.get("usage") or {}, data, request, profile, provider, reason)


class GeminiAdapter(ProtocolAdapter):
    def build_request(self, r, p, key):
        url = str(p.endpoint).rstrip("/") + "/models/" + quote(r.model, safe="") + ":generateContent"
        body = {"contents": [{"role": "model" if m.role == "assistant" else "user", "parts": [{"text": m.content}]}
                             for m in r.messages if m.role != "system"],
                "generationConfig": {"maxOutputTokens": r.max_output_tokens, "responseMimeType": "application/json",
                                     "responseJsonSchema": self.schema(r, p)}}
        system = "\n\n".join(m.content for m in r.messages if m.role == "system")
        if system:
            body["systemInstruction"] = {"parts": [{"text": system}]}
        return url, {"x-goog-api-key": key}, {**body, **p.extra_body}

    def parse_response(self, data, request, profile, provider):
        candidate, = data["candidates"]
        reason = candidate.get("finishReason")
        if reason != "STOP" or data.get("promptFeedback", {}).get("blockReason"):
            raise ValueError("模型输出未完成或被安全策略阻止")
        visible = [p for p in candidate["content"]["parts"] if not p.get("thought")]
        if any("text" not in p for p in visible):
            raise ValueError("模型返回非文本内容")
        return result("".join(p["text"] for p in visible), data.get("usageMetadata") or {},
                      data, request, profile, provider, reason)


class CohereAdapter(ProtocolAdapter):
    """Cohere V2 的请求和响应均按其原生协议转换。"""
    def build_request(self, r, p, key):
        messages = [m.model_dump() for m in r.messages]
        messages.insert(0, {"role": "system", "content": "仅输出符合所给 Schema 的 JSON 对象。"})
        body = {"model": r.model, "messages": messages, "max_tokens": r.max_output_tokens,
                "response_format": {"type": "json_object", "schema": self.schema(r, p)}, "stream": False}
        return str(p.endpoint), {"Authorization": "Bearer " + key}, {**body, **p.extra_body}

    def parse_response(self, data, request, profile, provider):
        reason = data.get("finish_reason")
        if reason != "COMPLETE" or data["message"].get("tool_calls"):
            raise ValueError("模型输出未完成或返回非约定工具")
        parts = data["message"]["content"]
        if any(p.get("type") != "text" for p in parts):
            raise ValueError("模型返回非文本内容")
        raw = (data.get("usage") or {}).get("tokens") or {}
        return result("".join(p["text"] for p in parts), raw, data, request, profile, provider, reason)


ADAPTERS = {"openai_chat": OpenAIChatAdapter(), "openai_responses": OpenAIResponsesAdapter(),
            "anthropic": AnthropicAdapter(), "gemini": GeminiAdapter(), "cohere": CohereAdapter()}


def encode_request(request, profile, api_key):
    return ADAPTERS[profile.protocol].build_request(request, profile, api_key)


def decode_response(data, request, profile, provider):
    return ADAPTERS[profile.protocol].parse_response(data, request, profile, provider)


class UnifiedLLMClient:
    """统一入口只发送一次请求，复用运行层预算、退避与检查点。"""
    def __init__(self, provider, profile, api_key, *, timeout=120, transport=None):
        self.provider, self.profile, self.api_key = provider, profile, api_key
        self.timeout, self.transport = timeout, transport

    async def call_once(self, request: LLMRequest):
        if not self.profile.enabled or request.model not in self.profile.models:
            raise ValueError("模型未在服务器目录启用")
        if not self.api_key.get_secret_value():
            raise ValueError("未配置模型凭据")
        adapter = ADAPTERS[self.profile.protocol]
        url, headers, body = adapter.build_request(request, self.profile, self.api_key.get_secret_value())
        async with httpx.AsyncClient(timeout=self.timeout, transport=self.transport, follow_redirects=False) as client:
            async with client.stream("POST", url, headers=headers, json=body) as response:
                data = bytearray()
                async for chunk in response.aiter_bytes():
                    data.extend(chunk)
                    if len(data) > 5_000_000:
                        raise ValueError("模型响应超过大小限制")
                # aiter_bytes() 已解压；重新包装时不能再次声明压缩编码。
                decoded_headers = response.headers.copy()
                decoded_headers.pop("content-encoding", None)
                decoded_headers.pop("content-length", None)
                buffered = httpx.Response(response.status_code, headers=decoded_headers,
                    content=bytes(data), request=response.request)
                buffered.raise_for_status()
                parsed = buffered.json()
        return adapter.parse_response(parsed, request, self.profile, self.provider)
