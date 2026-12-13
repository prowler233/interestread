"""从原有执行记录定位异常，不复制提示词、工具参数、正文或异常消息。"""
from sqlalchemy import case, func, literal, select, union_all

from src.db.database import fetch_page, now
from src.db.tables import analysis_messages, analysis_model_calls, analysis_sessions, analysis_tool_calls, processing_errors
from src.service.run_service import require_run
from src.tracing import trace_id


async def run_diagnostics(sessions, run_id, *, owner_id, limit, offset):
    run = await require_run(sessions, run_id, owner_id=owner_id)
    state = analysis_sessions.c
    async with sessions() as session:
        analysis = (await session.execute(select(state.id, state.expires_at, state.termination_reason)
            .where(state.run_id == run_id))).one_or_none()
    expired = bool(analysis and analysis.expires_at <= now())
    error = processing_errors.c
    stage = case((error.stage != "run", error.stage), (error.key != "", error.key), else_="run")
    entries = [select(error.occurred_at.label("at"), error.id, stage.label("stage"), error.error_type,
        func.jsonb_build_object("source_id", error.source_id, "attempts", error.attempts,
                                "http_status", error.http_status).label("context")).where(error.run_id == run_id)]
    if analysis and not expired:
        # 工具成功重试后只保留最终调用状态，从已有事件取回中间错误。
        message = analysis_messages.c
        event = message.content
        entries.append(select(message.created_at, message.id, literal("tool_retry"), event["error_type"].astext,
            func.jsonb_build_object("tool_call_id", event["tool_call_id"].astext,
                                    "attempt", event["attempt"], "delay_seconds", event["delay_seconds"]))
            .where(message.session_id == analysis.id, message.role == "event",
                   event["type"].astext == "retry_scheduled", event["kind"].astext == "tool"))
        for kind, table in (("model", analysis_model_calls), ("tool", analysis_tool_calls)):
            c = table.c
            details = ["turn_id", c.turn_id, "execution_version", c.execution_version,
                       "status", c.status, "duration_ms", c.duration_ms]
            if kind == "tool":
                details.extend(["tool", c.name, "task_id", c.task_id, "model_call_id", c.model_call_id,
                                "attempts", c.attempts, "http_status", c.result["http_status"]])
            else:
                details.extend(["model", c.model, "http_status", c.usage["http_status"],
                                "phase", c.request["payload"]["orchestration"]["phase"].astext])
            entries.append(select(func.coalesce(c.finished_at, c.started_at), c.id,
                case((c.status == "invalid", "model_validation"), else_=kind), c.error_type,
                func.jsonb_build_object(*details)).where(c.session_id == analysis.id,
                    c.status.in_(("invalid", "failed", "interrupted"))))
    events = union_all(*entries).subquery()
    page = await fetch_page(sessions, select(events).order_by(events.c.at.desc(), events.c.id),
                            select(func.count()).select_from(events), limit=limit, offset=offset)
    return {**page, "run_id": run_id, "trace_id": trace_id(run_id),
            "status": run["status"], "execution_version": run["execution_version"],
            "analysis_session_id": analysis.id if analysis else None, "trace_expired": expired,
            "termination_reason": analysis.termination_reason if analysis else None,
            "dispatch_error": run["dispatch_error"], "dispatch_attempts": run["dispatch_attempts"],
            "lease_expired": run["status"] == "running" and run["lease_expires_at"] <= now()}
