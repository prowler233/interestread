"""压缩近期消息，并从旧工具结果提取可追溯原文，保留调查进度。"""
import json
import math
import copy
from collections import defaultdict, deque
from typing import Any

from pydantic import Field

from src.analysis.agent.models import StrictModel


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


class ContextDigest(StrictModel):
    notes: str = Field(min_length=1, max_length=4000,
        description="压缩调查过程、已答问题及未决问题；这是工作记忆，不是事实证据，禁止编造引文。")


def token_bound(value):
    """无可靠 tokenizer 时使用 UTF-8 字节上界，不能冒充供应商实际 token 用量。"""
    return len(json.dumps(value, ensure_ascii=False).encode("utf-8"))


def remaining_budget(limits, usage):
    """可选的单次回答硬预算，与上下文压缩阈值及整个对话的累计用量分开。"""
    cap = limits.get("token_budget")
    return math.inf if cap is None else cap - usage.get("answer_budget_tokens", usage.get("budget_tokens", 0))


def fit_context(history, previous, max_chars, max_tokens, question):
    """按序列化后的实际字节上界收敛；中文、引号和非 ASCII 文本同样有界。"""
    limit = min(max_chars, max_tokens)
    while limit > 128:
        kept, summary, valuable = prune_context(history, limit, question)
        memory = merge_memory(previous, json.loads(summary) if summary else {}, min(8000, limit // 3))
        size = token_bound([kept, memory])
        if size <= max_tokens:
            return kept, memory, valuable
        limit = min(limit - 64, limit * max_tokens // size - 64)
    return [], {}, [message for message in history if message_score(message, question) >= 5]


def compression_batches(messages, max_tokens):
    """长消息分段、短消息合批；每个片段均保留角色和位置，原始消息仍由 SQL 保存。"""
    batch = []
    for message in messages:
        parts = [message]
        if token_bound([message]) > max_tokens:
            text = json.dumps(message["content"], ensure_ascii=False)
            parts, offset = [], 0
            while offset < len(text):
                length = min(len(text) - offset, max(1, max_tokens // 4))
                while True:
                    part = {"role": message["role"], "content": {"fragment": text[offset:offset + length],
                            "offset": offset, "total_chars": len(text)}}
                    if token_bound([part]) <= max_tokens or length == 1:
                        break
                    length = max(1, length // 2)
                parts.append(part)
                offset += length
        for part in parts:
            if batch and token_bound([*batch, part]) > max_tokens:
                yield batch
                batch = []
            batch.append(part)
    if batch:
        yield batch


def message_score(message, question):
    content = message.get("content", {})
    if message["role"] == "user":
        return 10
    if message["role"] == "assistant":
        return 8 if any(content.get(k) for k in ("final", "task_result", "reflection", "open_questions")) else 2
    result = content.get("result", {})
    if "error" in result or result.get("items") == []:
        return 1
    items = evidence_items(result)
    text = json.dumps(items, ensure_ascii=False).casefold()
    terms = [term for term in question.casefold().split() if len(term) > 1]
    return 5 + min(3, sum(term in text for term in terms)) if items else 2


def history_groups(history):
    """工具决定与其结果形成一个整体，裁剪边界不拆开调用与回填。"""
    groups = []
    for message in history:
        if (message["role"] == "tool" and groups
                and groups[-1][0]["role"] == "assistant"
                and groups[-1][0]["content"].get("tool_calls")):
            groups[-1].append(message)
        else:
            groups.append([message])
    return groups


async def micro_compact(history, archive, *, keep_recent=3, min_chars=2000, max_new_chars=10000,
                        new_result_budget=None):
    """先归档后替换；保护尚未被模型消费的结果和最近几个已消费结果。"""
    last_assistant = max((i for i, m in enumerate(history) if m["role"] == "assistant"), default=-1)
    consumed = [i for i, m in enumerate(history) if m["role"] == "tool" and i < last_assistant]
    older = set(consumed[:-keep_recent])
    unseen = [i for i, m in enumerate(history) if m["role"] == "tool" and i > last_assistant]
    new_size = sum(token_bound(history[i]["content"].get("result", {})) for i in unseen)
    result, removed = copy.deepcopy(history), []
    for i, message in enumerate(history):
        if message["role"] != "tool":
            continue
        content = message["content"]
        value = content.get("result", {})
        encoded = json.dumps(value, ensure_ascii=False)
        over_batch = i in unseen and new_result_budget is not None and new_size > new_result_budget
        if value.get("context_archive") and i not in older and not over_batch:
            continue
        if i not in older and len(encoded) <= max_new_chars and not over_batch:
            continue
        if len(encoded) <= min_chars:
            continue
        reference = value.get("context_archive") or await archive("tool", value)
        compacted = {"context_archive": reference, "original_chars": len(encoded),
            "notice": "工具结果已归档，使用 read_context(reference, offset, length) 回读。"}
        if i not in older:
            # 未消费的大结果仍交付预览；不让模型首次看到的内容变成空占位符。
            preview_chars = min(1000, min_chars // 2)
            if over_batch:
                preview_chars = min(preview_chars, max(64, new_result_budget // max(1, len(unseen)) // 4))
            compacted["preview"] = encoded[:preview_chars]
        if i in unseen:
            new_size += token_bound(compacted) - token_bound(value)
        result[i]["content"]["result"] = compacted
        removed.append(message)
    return result, removed


def prune_context(history, max_chars, question):
    """先精确去重再按价值/近期性选择；需要移除有用数据时交给有预算的模型摘要。"""
    seen, groups = set(), []
    for group in reversed(history_groups(history)):
        key = json.dumps(group, ensure_ascii=False, sort_keys=True)
        if key not in seen:
            seen.add(key)
            groups.append(group)
    groups.reverse()
    memory_budget = min(8000, max(0, max_chars // 3))
    selected, size = set(), 2
    latest_user = max((i for i, group in enumerate(groups) if any(m["role"] == "user" for m in group)), default=-1)
    ranked = sorted(range(len(groups)), key=lambda i: (
        100 if i == latest_user else 90 if i == len(groups) - 1 and any(m["role"] == "tool" for m in groups[i])
        else max(message_score(m, question) for m in groups[i]), i), reverse=True)
    for i in ranked:
        length = sum(len(json.dumps(m, ensure_ascii=False)) + 2 for m in groups[i])
        if size + length <= max_chars - memory_budget - 64:
            selected.add(i)
            size += length
    kept = [message for i, group in enumerate(groups) if i in selected for message in group]
    removed = [message for i, group in enumerate(groups) if i not in selected for message in group]
    summary = summarize_history(removed, memory_budget) if removed else ""
    valuable = [message for message in removed if message_score(message, question) >= 5]
    return kept, summary, valuable


def merge_memory(previous, current, max_chars):
    """合并跨轮记忆并限制体积；逐字摘录优先于模型生成的过程笔记。"""
    memory = {**previous, **current}
    if memory.get("notes"):
        memory["notes"] = memory["notes"][:max(0, max_chars // 3)]
    for key in ("source_excerpts", "checked_tools"):
        unique = {}
        for item in previous.get(key, []) + current.get(key, []):
            unique[json.dumps(item, sort_keys=True, ensure_ascii=False)] = item
        memory[key] = list(unique.values())[-16:]
    while len(json.dumps(memory, ensure_ascii=False)) > max_chars:
        if memory.get("checked_tools"):
            memory["checked_tools"].pop(0)
        elif memory.get("source_excerpts"):
            memory["source_excerpts"].pop(0)
        elif memory.get("open_questions"):
            memory["open_questions"].pop(0)
        elif len(memory.get("history_archives", [])) > 1:
            memory["history_archives"].pop(0)
        elif memory.get("notes"):
            memory.pop("notes")
        else:
            return {}
    return memory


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
