"""压缩近期消息，并从旧工具结果提取可追溯原文，保留调查进度。"""
import json
from collections import defaultdict, deque
from typing import Any

from pydantic import Field

from src.agent.models import StrictModel


class EvidenceMemory(StrictModel):
    news_item_id: str
    url: str
    title: str
    quote: str


class ToolMemory(StrictModel):
    name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    status: str


class InvestigationMemory(StrictModel):
    # 原文摘录不经过模型改写，避免压缩时引入未经证实的新事实。
    source_excerpts: list[EvidenceMemory] = Field(default_factory=list)
    checked_tools: list[ToolMemory] = Field(default_factory=list)
    open_questions: list[str] = Field(default_factory=list)
    limitations: list[str] = Field(default_factory=lambda: [
        "原文摘录是来源声称的内容，未独立核实；记忆仅保留部分证据，可重新调用工具读取。"])


def evidence_items(result):
    """按统一结果约定识别可引用来源，不把模型的行动说明当作证据。"""
    items = result.get("items", [result])
    if not isinstance(items, list):
        return []
    return [item for item in items if isinstance(item, dict)
            and isinstance(item.get("news_item_id"), str) and isinstance(item.get("url"), str)]


def summarize_history(history, max_chars):
    """摘要已查工具、未解决问题及带来源标识的逐字证据；始终返回完整 JSON。"""
    if max_chars < 512:
        return ""
    memory = InvestigationMemory()
    calls, excerpts = defaultdict(deque), {}
    for message in history:
        content = message["content"]
        if message["role"] == "assistant":
            memory.open_questions = [q[:300] for q in content.get("open_questions", []) if isinstance(q, str)][:10]
            for call in content.get("tool_calls", []):
                calls[call["name"]].append(call.get("arguments", {}))
        elif message["role"] == "tool":
            name, result = content.get("name", ""), content.get("result", {})
            arguments = calls[name].popleft() if calls[name] else {}
            memory.checked_tools.append(ToolMemory(name=name, arguments=content.get("arguments", arguments),
                status="failed" if "error" in result else "empty" if result.get("items") == [] else "completed"))
            memory.checked_tools = memory.checked_tools[-12:]
            for item in evidence_items(result):
                for field in ("title", "source_excerpt", "content"):
                    text = item.get(field)
                    if not isinstance(text, str) or not text.strip():
                        continue
                    quote = text[:500]
                    key = (item["news_item_id"], quote)
                    # 同一证据再次读取时更新位置，优先保留近期回查过的证据。
                    excerpts.pop(key, None)
                    excerpts[key] = EvidenceMemory(news_item_id=item["news_item_id"], url=item["url"],
                        title=str(item.get("title", ""))[:200], quote=quote)
                    while len(excerpts) > 16:
                        excerpts.pop(next(iter(excerpts)))
    memory.source_excerpts = list(excerpts.values())
    while len(encoded := json.dumps(memory.model_dump(mode="json"), ensure_ascii=False)) > max_chars:
        if memory.checked_tools:
            memory.checked_tools.pop(0)
        elif memory.source_excerpts:
            memory.source_excerpts.pop(0)
        elif memory.open_questions:
            memory.open_questions.pop(0)
        else:
            return ""
    return encoded


def compact_context(history, max_chars):
    """在预留的输入空间内保留近期完整消息，旧消息保存为可引用证据记忆。"""
    memory_budget = min(8000, max(0, max_chars // 3))
    recent = []
    for message in reversed(history):
        candidate = [message, *recent]
        if len(json.dumps(candidate, ensure_ascii=False)) > max_chars - memory_budget - 64:
            break
        recent = candidate
    removed = history[:len(history) - len(recent)]
    return recent, summarize_history(removed, memory_budget) if removed else ""
