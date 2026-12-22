"""分析任务的生命周期、恢复执行和受认证保护的追踪查询。"""
import asyncio
import logging
from src.telemetry.tracing import log_event, span, trace_id
from contextlib import suppress

from sqlalchemy import column, func, or_, select
from sqlalchemy.dialects.postgresql import JSONB
from src.llm.client import AIClient
from src.analysis.agent.loop import AgentLoop
from src.analysis.agent.hooks import HookBlocked, HookError, HookRegistry
from src.analysis.agent.models import AgentLimit, AnalysisResult, ModelAttemptsExhausted
from src.contracts.errors import stop_error
from src.analysis.agent.tools import ToolRegistry
from src.analysis.store import AnalysisStore, purge_expired_traces
from src.analysis.checkpoint import AgentCheckpoint, CheckpointUnavailable
from src.analysis.tools.news_tools import NewsTools, align_delivery
from src.db.database import ExecutionLost, fetch_page, now
from src.db.tables import analysis_messages, analysis_model_calls, analysis_sessions, analysis_tool_calls, processing_runs
from src.tasks.failures import ProcessingError, save_run_failure
from src.tasks.runs import (RunNotFound, RunResultUnavailable, begin_run, maintain_run_lease,
                                     mark_terminated, raise_if_lease_lost, require_run)

logger = logging.getLogger(__name__)

MODEL_FAILURE_MESSAGES = {
    "model_payment_required": "模型服务返回 HTTP 402，请检查服务商账户余额或计费状态。若原任务仍在时限内，可恢复任务。",
    "model_access_denied": "模型服务拒绝访问，请检查服务端凭据和模型权限。若原任务仍在时限内，可恢复任务。",
}


def build_analysis_hooks(limits):
    """服务器端的扩展组装入口，为每次分析执行创建独立的钩子注册表。"""
    hooks = HookRegistry(timeout=limits.get("hook_timeout", 5))

    async def log_progress(event):
        ctx = event.context
        record = {"event_id": str(event.event_id),
                  "analysis_session_id": str(ctx.analysis_session_id),
                  "execution_version": ctx.execution_version, "attempt": ctx.attempt}
        for name in ("turn_id", "model_call_id", "tool_call_id"):
            value = getattr(ctx, name)
            if value is not None:
                record[name] = str(value)
        for name in ("name", "status", "error_type", "duration_ms", "resume_count", "span_id"):
            if name in event.data:
                record[name] = event.data[name]
        level = logging.INFO if event.name in ("agent_start", "agent_end") else logging.DEBUG
        log_event(logger, logging.WARNING if record.get("error_type") else level,
                  f"agent_{event.name}", run_id=ctx.run_id, **record)

    for name in ("agent_start", "agent_end", "turn_start", "turn_end", "after_model", "after_tool", "on_error"):
        hooks.on(name, log_progress, name="structured_progress")
    return hooks


def build_analysis_tools(sessions, store=None):
    """在业务服务组装首批工具，循环本身不依赖资讯业务。"""
    owner_id = store.owner_id if store else None
    registries = (NewsTools(sessions, store if store and (store.snapshot.get("collection") is not None
                            or store.snapshot.get("investigation_scope")) else None,
                            owner_id=owner_id, search_protocol=store.snapshot.get(
                                "news_search_protocol", "literal_v1") if store else "terms_v2"),)
    if store is not None and store.snapshot.get("collection") is not None:
        for registry in registries:
            for tool in registry.tools.values():
                tool.cache_scope = store.collection_revision
        from src.analysis.tools.collection_tools import CollectionTools
        registries = (*registries, CollectionTools(store))
    if store is not None:
        from src.analysis.tools.web_tools import WebTools
        from src.analysis.tools.statistics_tools import StatisticsTools
        registries = (*registries, WebTools(store), StatisticsTools(store))
    if store is not None and store.snapshot.get("screening_protocol") == "relevance_v1":
        from src.analysis.tools.screening_tools import ScreeningTools
        registries = (*registries, ScreeningTools(store))
    if store is not None and store.snapshot.get("checkpoint_protocol") == "redis_v1":
        from src.analysis.tools.context_tools import ContextTools
        registries = (*registries, ContextTools(store))
    tools = ToolRegistry(tool for registry in registries for tool in registry.tools.values())
    if store is not None and store.snapshot.get("investigation_scope") == "library":
        from src.analysis.scope import EXTERNAL_TOOLS
        tools = ToolRegistry(tool for name, tool in tools.tools.items() if name not in EXTERNAL_TOOLS)
    for name in ("collect_news", "refresh_sources", "search_sources", "read_news", "fetch_news_content",
                 "search_news", "list_screening"):
        if name in tools.tools:
            tools.tools[name].on_truncate = align_delivery
    return tools


async def execute_analysis(sessions, run_id, snapshot, *, client=None, tools=None, hooks=None):
    # 领取任务前先检查投递数据，确保无效任务也能被标记为失败。
    snapshot["analysis"]["limits"]
    version, snapshot = await begin_run(sessions, run_id, snapshot)
    if version is None:
        return
    async with maintain_run_lease(sessions, run_id, version) as check:
        with span("agent.execute"):
            await _execute_claimed_analysis(sessions, run_id, snapshot, version, check, client, tools, hooks)


async def _execute_claimed_analysis(sessions, run_id, snapshot, version, check, client, tools, hooks):
    store = AnalysisStore(sessions, run_id, version, snapshot["analysis"])
    opened = False
    loop = None

    async def finish(status, reason):
        if loop is not None:
            await loop.finish(status, reason)
        else:
            await store.finish(status, reason)
    stage = "trace_cleanup"
    try:
        await purge_expired_traces(sessions)
        stage = "session_open"
        await store.open()
        opened = True
        if client is None:
            stage = "model_setup"
            from src.analysis.providers import execution_settings
            settings = await execution_settings(sessions, run_id, snapshot["analysis"]["ai"])
            from functools import partial
            from src.analysis.providers import execution_key
            client = AIClient(settings, prompt=snapshot["analysis"]["prompt"],
                credential_loader=partial(execution_key, sessions, run_id, snapshot["analysis"]["ai"]))
            secrets = (settings.api_key.get_secret_value(),)
        else:
            secrets = ()
        stage = "agent_setup"
        registry = hooks if hooks is not None else build_analysis_hooks(store.limits)
        loop = AgentLoop(store, client, tools if tools is not None else build_analysis_tools(sessions, store),
                         check, secrets=secrets, hooks=registry)
        state = await store.state()
        remaining = max(0, (state["deadline_at"] - now()).total_seconds())
        stage = "agent_loop"
        async with asyncio.timeout(remaining):
            await loop.run()
    except ExecutionLost:
        raise
    except asyncio.CancelledError as exc:
        raise_if_lease_lost(exc)
        # 执行进程退出后允许恢复；如果用户已取消任务，数据库中的执行权已经被撤销。
        with suppress(ExecutionLost):
            if opened:
                await store.finish("failed", "worker_interrupted")
            else:
                await mark_terminated(sessions, run_id, version, "failed")
        raise
    except (AgentLimit, TimeoutError) as exc:
        if not opened:
            await save_run_failure(sessions, run_id, version, ProcessingError(stage="run",
                error_type=type(exc).__name__, reason="分析会话初始化未完成", key=stage))
            await mark_terminated(sessions, run_id, version, "failed")
            raise
        reason = str(exc) if isinstance(exc, AgentLimit) else "deadline"
        state = await store.state()
        if state["status"] in ("success", "partial", "cancelled"):
            # 终态观察钩子可能耗尽任务剩余时限，但业务结果已经提交，不应再次改写状态。
            return
        await finish("partial" if state["evidence"] else "failed", reason)
    except ModelAttemptsExhausted as exc:
        reason = str(exc)
        await save_run_failure(sessions, run_id, version, ProcessingError(stage="run",
            error_type=type(exc).__name__, reason=MODEL_FAILURE_MESSAGES.get(reason, reason), key="analysis_retry_exhausted",
            error_code=stop_error(reason).code))
        await finish("failed", reason)
    except HookError as exc:
        await save_run_failure(sessions, run_id, version, ProcessingError(stage="run",
            error_type=type(exc).__name__, reason="分析被扩展策略拒绝或策略处理失败，详见分析进度事件", key="analysis_hook"))
        await finish("failed", "hook_blocked" if isinstance(exc, HookBlocked) else "hook_error")
    except CheckpointUnavailable as exc:
        await save_run_failure(sessions, run_id, version, ProcessingError(stage="run",
            error_type=type(exc).__name__, reason="Redis 会话存储暂不可用；修复后可按原预算恢复。", key="agent_checkpoint"))
        if opened:
            await finish("failed", "checkpoint_unavailable")
        else:
            await mark_terminated(sessions, run_id, version, "failed")
    except Exception as exc:
        await save_run_failure(sessions, run_id, version, ProcessingError(stage="run",
            error_type=type(exc).__name__, reason="分析未完成，请检查异常环节和已有记录。", key=stage))
        if opened:
            await finish("failed", "model_or_runtime_error")
        else:
            await mark_terminated(sessions, run_id, version, "failed")
        raise


async def analysis_state(sessions, run_id, *, owner_id=None):
    await require_run(sessions, run_id, owner_id=owner_id)
    async with sessions() as session:
        row = (await session.execute(select(analysis_sessions).where(
            analysis_sessions.c.run_id == run_id))).mappings().one_or_none()
    return dict(row) if row else None


async def analysis_result(sessions, run_id, *, run=None, owner_id=None):
    run = run or await require_run(sessions, run_id, owner_id=owner_id)
    if run["status"] in ("queued", "running", "paused"):
        raise RunResultUnavailable("分析尚未结束，请继续查询状态")
    state = await analysis_state(sessions, run_id, owner_id=owner_id)
    analysis = state["final_result"] if state and run["status"] in ("success", "partial") else None
    return AnalysisResult(run_id=run_id, analysis_session_id=state["id"] if state else None,
        status=run["status"], analysis=analysis,
        sources=run["summary"].get("sources", []) if analysis else [],
        presentation=run["summary"].get("presentation"),
        termination_reason=state["termination_reason"] if state else "not_started",
        termination_error=stop_error(state["termination_reason"]).model_dump(mode="json")
            if state and state["termination_reason"] and state["termination_reason"] != "completed" else None,
        usage=state["usage"] if state else {})


async def analysis_progress(sessions, run_id, *, owner_id, limit, offset):
    """读取本人任务的计划与调用摘要。轮询不返回模型消息、工具输入输出或证据正文。"""
    run, state, tool = processing_runs.c, analysis_sessions.c, analysis_tool_calls.c
    snapshot = run.config_snapshot
    async with sessions() as session:
        row = (await session.execute(select(
            run.status, run.started_at, run.finished_at, snapshot["analysis"]["question"].astext,
            state.id, state.expires_at, state.plan_state, state.termination_reason,
            state.final_result["summary"].astext.is_not(None).label("has_result"), state.usage,
            snapshot["analysis"].label("analysis"), run.summary,
        ).select_from(processing_runs.outerjoin(analysis_sessions, state.run_id == run.id)).where(
            run.id == run_id, run.owner_id == owner_id,
            snapshot["execution"]["resolved_mode"].astext == "agent"))).one_or_none()
        if not row:
            raise RunNotFound(run_id)
        status, started, finished, question, session_id, expires, plan, reason, has_result, usage, analysis, summary = row
        expired = bool(expires and expires <= now())
        result = {"run_id": run_id, "trace_id": trace_id(run_id), "status": status,
                  "question": question, "started_at": started, "finished_at": finished,
                  "termination_reason": reason, "expired": expired, "plan": None,
                  "termination_error": stop_error(reason).model_dump(mode="json") if reason and reason != "completed" else None,
                  "report_ready": has_result and status in ("success", "partial"),
                  "tools": None, "screening": None, "retained": []}
        from src.analysis.conversation import followup_block
        conversation = analysis.get("conversation", {})
        blocked = ("请等待本轮调查结束后再追问。" if status not in ("success", "partial") else
            "这一轮已有后续追问，请前往最新一轮继续。" if summary.get("followup_run_id") else
            followup_block({"expires_at": expires, "usage": usage}, analysis) if session_id else "调查会话尚未建立。")
        result["conversation"] = {**conversation, "question_index": conversation.get("question_index", 1),
            "next_run_id": summary.get("followup_run_id"), "can_followup": blocked is None,
            "blocked_reason": blocked, "tokens_used": (usage or {}).get("budget_tokens", 0),
            "compression_threshold": analysis["limits"].get("trim_threshold_tokens", 64000),
            "context_tokens_upper_bound": None, "model_calls": (usage or {}).get("model_calls", 0)}
        activity = {"archives": 0, "reads": 0, "compactions": 0, "compression_failures": 0}
        if session_id:
            m = analysis_messages.c
            event_kind = m.content["type"].astext.label("event_kind")
            event_status = m.content["status"].astext.label("event_status")
            rows = (await session.execute(select(event_kind, event_status, func.count())
                .where(m.session_id == session_id, m.role == "event", event_kind.in_(
                    ("context_archived", "context_read", "context_trimmed", "context_compression_result")))
                .group_by("event_kind", "event_status"))).all()
            fields = {"context_archived": "archives", "context_read": "reads", "context_trimmed": "compactions"}
            for kind, outcome, count in rows:
                if kind in fields:
                    activity[fields[kind]] += count
                elif outcome == "failed":
                    activity["compression_failures"] += count
        result["conversation"]["context_activity"] = activity
        if session_id and not expired and analysis.get("checkpoint_protocol") == "redis_v1":
            try:
                stats = await AgentCheckpoint(session_id).stats()
                result["conversation"]["context_tokens_upper_bound"] = stats.get("tokens_upper_bound")
            except CheckpointUnavailable:
                pass  # Redis 故障时仍允许查看 SQL 中的历史对话与报告。
        if expired or not session_id:
            return result
        if plan:
            result["plan"] = {"phase": plan["phase"], "replans": plan.get("replans", 0),
                "tasks": [{k: task.get(k) for k in ("id", "description", "status", "depends_on",
                                                      "completion_conditions")} for task in plan.get("tasks", [])]}
        calls = select(tool.id, tool.task_id, tool.name, tool.status, tool.started_at,
            tool.finished_at, tool.attempts, tool.reused, tool.trace_id).where(tool.session_id == session_id)
        total = await session.scalar(select(func.count()).select_from(analysis_tool_calls)
                                     .where(tool.session_id == session_id))
        items = (await session.execute(calls.order_by(tool.started_at.desc().nulls_first(),
            tool.position, tool.id).offset(offset).limit(limit))).mappings().all()
        result["tools"] = {"items": [dict(item) for item in items], "total": total}
        # 只提取已交付候选的筛选状态与来源，避免把缓存快照随轮询传回。
        entry = func.jsonb_each(state.evidence).table_valued("key", column("value", JSONB))
        value = entry.c.value
        candidates = (await session.execute(select(entry.c.key, value["screening"]["status"].astext,
            value["title"].astext, value["url"].astext).select_from(analysis_sessions.join(
                entry, state.id == session_id)).where(value["screening"]["status"].astext.is_not(None)))).all()
        counts = dict.fromkeys(("keep", "pending", "skip", "defer"), 0)
        for key, decision, title, url in candidates:
            if decision in counts:
                counts[decision] += 1
            if decision == "keep":
                result["retained"].append({"news_item_id": key, "title": title, "url": url})
        result["screening"] = counts
        return result


async def analysis_trace(sessions, run_id, kind, *, limit, offset, owner_id=None):
    state = await analysis_state(sessions, run_id, owner_id=owner_id)
    if not state or state["expires_at"] <= now():
        return {"items": [], "total": 0, "limit": limit, "offset": offset, "trace_id": trace_id(run_id),
                "expired": bool(state), "analysis_session_id": state["id"] if state else None}
    table = {"messages": analysis_messages, "model_calls": analysis_model_calls,
             "tool_calls": analysis_tool_calls}[kind]
    condition = table.c.session_id == state["id"]
    order = table.c.sequence if kind == "messages" else table.c.started_at
    page = await fetch_page(sessions, select(table).where(condition).order_by(order, table.c.id),
        select(func.count()).select_from(table).where(condition), limit=limit, offset=offset)
    return {**page, "expired": False, "analysis_session_id": state["id"], "trace_id": trace_id(run_id)}


async def analysis_dialogue(sessions, run_id, *, owner_id=None, limit=20, offset=0):
    """按账户分页读取事件的用户问题和最终回答，不返回内部决策及工具消息。"""
    from uuid import UUID
    run = await require_run(sessions, run_id, owner_id=owner_id)
    analysis = run["config_snapshot"].get("analysis")
    if not analysis:
        raise RunNotFound(run_id)
    root = UUID(analysis.get("conversation", {}).get("root_run_id", str(run_id)))
    r, s = processing_runs.c, analysis_sessions.c
    condition = (r.owner_id == owner_id, or_(r.id == root,
        r.config_snapshot["analysis"]["conversation"]["root_run_id"].astext == str(root)))
    async with sessions() as session:
        total = await session.scalar(select(func.count()).select_from(processing_runs).where(*condition))
        rows = (await session.execute(select(r.id.label("run_id"), r.status, r.started_at,
            r.config_snapshot["analysis"]["question"].astext.label("question"),
            s.final_result["summary"].astext.label("answer"),
            r.config_snapshot["analysis"]["selected_news"].label("selected_news")
        ).select_from(processing_runs.outerjoin(analysis_sessions, s.run_id == r.id)).where(*condition)
            .order_by(r.started_at.desc(), r.id.desc()).offset(offset).limit(limit))).mappings().all()
    return {"items": [dict(row) for row in reversed(rows)], "total": total, "limit": limit, "offset": offset}
