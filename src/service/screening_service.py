"""候选相关性筛选业务：只记取舍，不产生事件分析结论。"""
import hashlib
import json

from sqlalchemy import update

from src.agent.models import CompletionIssue
from src.db.database import now
from src.db.tables import analysis_sessions

PROTOCOL = "relevance_v1"
CANDIDATE_TOOLS = frozenset(("search_news", "web_search", "refresh_sources", "search_sources",
                           "collect_news", "read_news", "read_event", "fetch_news_content", "paper_info"))


def enabled(snapshot):
    return snapshot.get("screening_protocol") == PROTOCOL


def progress(evidence):
    counts = {status: 0 for status in ("pending", "keep", "skip", "defer")}
    for item in evidence.values():
        status = item.get("screening", {}).get("status")
        if status in counts:
            counts[status] += 1
    return counts


def delivered_candidate(saved, item):
    """仅登记真正交付模型的资讯，未交付的 Redis 候选不自动视为已筛。"""
    saved.setdefault("screening", {"status": "pending", "reason": "", "updated_at": None})
    fields = saved.setdefault("screening_input", {})
    for key in ("news_item_id", "url", "title", "source_excerpt", "content", "source_id", "channel", "published_at"):
        if item.get(key) or key not in fields:
            fields[key] = item.get(key)


def retained_body_excerpt(state):
    """从当前子任务已交付的保留项取原文短摘录，避免上下文压缩抹掉成功正文。"""
    excerpts = []
    for key in state["plan_state"]["evidence_ids"]:
        item = state["evidence"].get(key, {})
        fields = item.get("screening_input", {})
        body = fields.get("content") or ""
        if item.get("screening", {}).get("status") == "keep" and body:
            start = min(700, len(body) // 4)
            excerpts.append({"news_item_id": key, "title": fields.get("title"),
                             "content": body[start:start + 650]})
        if len(excerpts) == 3:
            break
    return excerpts


def validate_action(state, action):
    """在提交分析前要求完成相关性标记；引用只能来自保留项。"""
    evidence = state["evidence"]
    pending = progress(evidence)["pending"]
    if pending and action.tool_calls and any(
            call.name not in ("screen_news", "list_screening") for call in action.tool_calls):
        raise CompletionIssue("有已交付候选尚未筛选，请先用 screen_news 标记保留/跳过/待定；必要时 list_screening 查看。")
    analyses = [value for value in (action.final, action.task_result.analysis if action.task_result else None) if value]
    if pending and (analyses or action.reflection or action.replan_reason):
        raise CompletionIssue("已交付候选尚未筛完，先提交相关性取舍，不得直接提交分析、复核或跳过筛选。")
    citations = [citation for analysis in analyses for finding in analysis.findings for citation in finding.citations]
    if action.reflection:
        citations.extend(citation for check in action.reflection.checks for citation in check.citations)
    if progress(evidence)["defer"] and any(not analysis.limitations for analysis in analyses):
        raise CompletionIssue("仍有待定候选未纳入证据，提交分析时须在 limitations 说明这一范围限制。")
    if any(evidence.get(str(citation.news_item_id), {}).get("screening", {}).get("status") != "keep"
           for citation in citations):
        raise CompletionIssue("分析引用只能使用 screen_news 标记为 keep 的资讯；待定或跳过项需先重新筛选。")


def validate_tool(state, name, args):
    """缓存命中前也检查读取权限，避免已跳过资讯复用先前的正文结果。"""
    if name not in ("read_news", "paper_info", "news_history", "fetch_news_content"):
        return
    if progress(state["evidence"])["pending"]:
        raise ValueError("仍有已交付候选未筛选，先提交相关性取舍再读取或补取正文")
    identity, url = args.get("news_item_id"), args.get("url")
    items = ([state["evidence"].get(str(identity), {})] if identity is not None else
             [item for item in state["evidence"].values() if item.get("url") == str(url)])
    if any(item.get("screening", {}).get("status") in ("pending", "skip") for item in items):
        raise ValueError("资讯未筛选或已跳过，先用 screen_news 标记为保留或待定，再读取/补取正文")


class ScreeningService:
    def __init__(self, store):
        self.store = store

    async def request_scope(self):
        # 每个修改调用独立防重，允许 keep → skip → keep 的同参数再次生效。
        calls = await self.store.pending_tools()
        return str(next(call["id"] for call in calls if call["name"] == "screen_news"))

    async def revision(self):
        state = await self.store.state()
        data = {key: {"status": value.get("screening"), "input": value.get("screening_input")}
                for key, value in state["evidence"].items() if "screening" in value}
        return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()

    async def screen(self, args, context):
        if not context or not context.idempotency_key:
            raise ValueError("缺少筛选幂等上下文")
        store = self.store
        async with store.transaction() as session:
            state = await store.state(session)
            evidence = {key: dict(value) for key, value in state["evidence"].items()}
            identities = [str(decision.news_item_id) for decision in args.decisions]
            if len(identities) != len(set(identities)):
                raise ValueError("同批筛选不能重复提交资讯 ID")
            if any(key not in evidence or "screening" not in evidence[key] for key in identities):
                raise ValueError("只能筛选当前会话已经交付的资讯")
            stamp = now().isoformat()
            for decision in args.decisions:
                key = str(decision.news_item_id)
                if (store.snapshot.get("semantic_v1") and decision.status=="keep" and
                        not evidence[key].get("screening_input",{}).get("content","")):
                    raise ValueError("只有标题或摘要的线索请先标为 defer 并补取正文，无法取得可标为 skip")
                previous = evidence[key]["screening"]
                # 中断重放同一调用，不覆盖后续筛选状态，也不重复写业务事件。
                if str(context.tool_call_id) in previous.get("applied_requests", []):
                    continue
                evidence[key]["screening"] = {
                    "status": decision.status, "reason": decision.reason, "updated_at": stamp,
                    "tool_call_id": str(context.tool_call_id),
                    "applied_requests": [*previous.get("applied_requests", []), str(context.tool_call_id)]}
            await session.execute(update(analysis_sessions).where(
                analysis_sessions.c.id == store.session_id).values(evidence=evidence))
        return {"decisions": [{"news_item_id": key, "status": evidence[key]["screening"]["status"]}
                              for key in identities], "counts": progress(evidence),
                "scope": "仅记录与调查问题的相关性，不是事件事实或分析结论"}

    async def list(self, args):
        state = await self.store.state()
        evidence = state["evidence"]
        items = [{**item.get("screening_input", {}), "news_item_id": key,
                  "status": item["screening"]["status"], "reason": item["screening"]["reason"]}
                 for key, item in evidence.items() if "screening" in item
                 and (args.status == "all" or item["screening"]["status"] == args.status)]
        items.sort(key=lambda item: item["news_item_id"])
        limit = min(args.limit, self.store.limits.get("candidate_batch_size", 20))
        return {"items": items[args.offset:args.offset + limit], "total": len(items),
                "offset": args.offset, "limit": limit, "counts": progress(evidence)}
