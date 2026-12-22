"""同一事件的串行追问；每轮报告独立保存，预算、证据和上下文沿链传递。"""
import copy
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import func, select, update

from src.analysis.checkpoint import AgentCheckpoint
from src.analysis.store import AnalysisStore
from src.db.database import now
from src.db.tables import analysis_model_calls, analysis_sessions, processing_runs
from src.tasks.runs import RunNotFound, enqueue_followup


class FollowupConflict(ValueError):
    pass


def followup_block(state, analysis):
    if not state or state["expires_at"] <= now():
        return "会话已过保留期，请发起新的调查。"
    return None


async def ask_followup(sessions, parent_id, body, *, owner_id=None, limits=None):
    # 固定父任务与请求 ID 生成子 ID，网络重试不会创建另一轮。
    child_id = uuid5(parent_id, str(body.request_id))
    from src.analysis.references import selected_news
    from src.news.library import NewsNotFound
    async with sessions.begin() as session:
        parent = (await session.execute(select(processing_runs).where(processing_runs.c.id == parent_id,
            processing_runs.c.owner_id == owner_id).with_for_update())).mappings().one_or_none()
        if parent is None:
            raise RunNotFound(parent_id)
        successor = parent["summary"].get("followup_run_id")
        if successor:
            if successor == str(child_id):
                child = (await session.execute(select(processing_runs).where(processing_runs.c.id == child_id,
                    processing_runs.c.owner_id == owner_id))).mappings().one_or_none()
                if (child and child["config_snapshot"]["analysis"]["question"] == body.question
                        and [item["news_item_id"] for item in child["config_snapshot"]["analysis"].get("selected_news", [])]
                        == list(dict.fromkeys(str(item) for item in body.selected_news_ids))):
                    return child_id
            raise FollowupConflict("这一轮已有后续追问，请前往最新一轮继续。")
        snapshot = copy.deepcopy(parent["config_snapshot"])
        analysis = snapshot.get("analysis")
        if not analysis or parent["status"] not in ("success", "partial"):
            raise FollowupConflict("请等待本轮调查结束后再追问。")
        if analysis.get("context_protocol") != "threshold_v2":
            # 旧实现把 64k 当成整段对话的消耗上限；后续追问迁移为上下文阈值策略。
            analysis["limits"].update(token_budget=None, trim_threshold_tokens=64000,
                                      max_context_chars=max(320000, analysis["limits"]["max_context_chars"]))
            analysis["context_protocol"] = "threshold_v2"
        state = (await session.execute(select(analysis_sessions).where(
            analysis_sessions.c.run_id == parent_id))).mappings().one_or_none()
        if state and "model_calls" not in state["usage"]:
            state = dict(state)
            state["usage"] = {**state["usage"], "model_calls": await session.scalar(
                select(func.count()).select_from(analysis_model_calls).where(analysis_model_calls.c.session_id == state["id"]))}
        reason = followup_block(state, analysis)
        if reason:
            raise FollowupConflict(reason)
        try:
            analysis["selected_news"] = await selected_news(sessions, body.selected_news_ids, owner_id=owner_id)
        except NewsNotFound:
            raise FollowupConflict("选中的资讯已删除或不可访问，请重新选择。") from None
        store = AnalysisStore(sessions, parent_id, parent["execution_version"], analysis)
        history, memory, _ = await store.context_history()
        # 种子保留上轮最后响应；在 Worker 的裁剪节点统一压缩，不能在 API 中先丢掉有用内容。
        conversation = analysis.get("conversation", {})
        analysis.update(question=body.question, checkpoint_protocol="redis_v1", conversation={
            "root_run_id": conversation.get("root_run_id", str(parent_id)), "parent_run_id": str(parent_id),
            "question_index": conversation.get("question_index", 1) + 1,
            "original_question": conversation.get("original_question", analysis["question"])})
        # 先保存种子；数据库提交失败只会遗留有 TTL 的不可访问缓存。
        checkpoint = AgentCheckpoint(uuid5(NAMESPACE_URL, f"{child_id}:analysis"))
        await checkpoint.seed({"history": history, "memory": memory, "evidence": state["evidence"],
            "usage": state["usage"]}, ttl=analysis["limits"]["trace_retention_days"] * 86400)
        await enqueue_followup(session, snapshot, child_id, owner_id=owner_id, limits=limits)
        await session.execute(update(processing_runs).where(processing_runs.c.id == parent_id).values(
            summary={**parent["summary"], "followup_run_id": str(child_id)}))
    return child_id
