"""分析任务的生命周期、恢复执行和受认证保护的追踪查询。"""
import asyncio
import json
import logging
from src.tracing import span, trace_id
from contextlib import suppress

from sqlalchemy import func, select
from src.ai_client import AIClient, AISettings
from src.agent.loop import AgentLoop
from src.agent.hooks import HookBlocked, HookError, HookRegistry
from src.agent.models import AgentLimit, AnalysisResult, ModelAttemptsExhausted
from src.agent.tools import ToolRegistry
from src.db.analysis_store import AnalysisStore, purge_expired_traces
from src.tools.news_tools import NewsTools, align_delivery
from src.tools.event_tools import EventTools
from src.db.database import ExecutionLost, fetch_page, now
from src.db.tables import analysis_messages, analysis_model_calls, analysis_sessions, analysis_tool_calls
from src.db.failures import ProcessingError, save_run_failure
from src.service.run_service import (RunResultUnavailable, begin_run, maintain_run_lease,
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
        record = {"event": f"agent_{event.name}", "event_id": str(event.event_id),
                  "run_id": str(ctx.run_id), "trace_id": trace_id(ctx.run_id),
                  "analysis_session_id": str(ctx.analysis_session_id),
                  "execution_version": ctx.execution_version, "attempt": ctx.attempt}
        for name in ("turn_id", "model_call_id", "tool_call_id"):
            value = getattr(ctx, name)
            if value is not None:
                record[name] = str(value)
        for name in ("name", "status", "error_type", "duration_ms", "resume_count", "reason"):
            if name in event.data:
                record[name] = event.data[name]
        logger.info(json.dumps(record, ensure_ascii=False))

    for name in ("agent_start", "agent_end", "turn_start", "turn_end", "after_model", "after_tool", "on_error"):
        hooks.on(name, log_progress, name="structured_progress")
    return hooks


def build_analysis_tools(sessions, store=None):
    """在业务服务组装首批工具，循环本身不依赖资讯或事件业务。"""
    owner_id = store.owner_id if store else None
    registries = (NewsTools(sessions, store if store and store.snapshot.get("collection") is not None else None,
                            owner_id=owner_id, search_protocol=store.snapshot.get(
                                "news_search_protocol", "literal_v1") if store else "terms_v2"), EventTools(sessions, owner_id=owner_id))
    if store is not None and store.snapshot.get("collection") is not None:
        for registry in registries:
            for tool in registry.tools.values():
                tool.cache_scope = store.collection_revision
        from src.tools.collection_tools import CollectionTools
        registries = (*registries, CollectionTools(store))
    if store is not None:
        from src.tools.web_tools import WebTools
        from src.tools.statistics_tools import StatisticsTools
        registries = (*registries, WebTools(store), StatisticsTools(store))
    if store is not None and store.snapshot.get("screening_protocol") == "relevance_v1":
        from src.tools.screening_tools import ScreeningTools
        registries = (*registries, ScreeningTools(store))
    tools = ToolRegistry(tool for registry in registries for tool in registry.tools.values())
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
        with span("agent.execute", execution_version=version):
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
            from src.service.llm_service import execution_settings
            settings = await execution_settings(sessions, run_id, snapshot["analysis"]["ai"])
            from functools import partial
            from src.service.llm_service import execution_key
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
            error_type=type(exc).__name__, reason=MODEL_FAILURE_MESSAGES.get(reason, reason), key="analysis_retry_exhausted"))
        await finish("failed", reason)
    except HookError as exc:
        await save_run_failure(sessions, run_id, version, ProcessingError(stage="run",
            error_type=type(exc).__name__, reason="分析被扩展策略拒绝或策略处理失败，详见分析进度事件", key="analysis_hook"))
        await finish("failed", "hook_blocked" if isinstance(exc, HookBlocked) else "hook_error")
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
    if run["status"] in ("queued", "running"):
        raise RunResultUnavailable("分析尚未结束，请继续查询状态")
    state = await analysis_state(sessions, run_id, owner_id=owner_id)
    analysis = state["final_result"] if state and run["status"] in ("success", "partial") else None
    return AnalysisResult(run_id=run_id, analysis_session_id=state["id"] if state else None,
        status=run["status"], analysis=analysis,
        sources=run["summary"].get("sources", []) if analysis else [],
        presentation=run["summary"].get("presentation"),
        termination_reason=state["termination_reason"] if state else "not_started",
        usage=state["usage"] if state else {})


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
