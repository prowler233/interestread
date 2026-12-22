"""用执行权版本保护检查点；先提交模型决定，再执行对应工具。"""
import hashlib
import json
from contextlib import asynccontextmanager
from datetime import timedelta
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from sqlalchemy import delete, func, or_, select, update
from src.db.mysql import insert

from src.analysis.agent.models import AgentLimit, ToolCallBusy, ToolCallConflict, ToolClaim
from src.analysis.agent.context import evidence_items, remaining_budget
from src.analysis.agent.privacy import redact_context
from src.contracts.errors import classify_failure, error_info
from src.analysis.checkpoint import AgentCheckpoint
from src.analysis.agent.planning import PlanManager, PlanState
from src.analysis.agent.phases import closing_reserve, reviewed_findings, supported_findings
from src.db.tables import (
    analysis_messages as messages,
    analysis_model_calls as models,
    analysis_sessions as sessions_table,
    analysis_tool_calls as tools,
    processing_runs,
)
from src.db.database import ExecutionLost, guard, now
from src.telemetry.tracing import span, trace, trace_id
from src.tasks.failures import business_record, retry_class


def key_for(name, arguments, version="1"):
    """由工具版本和规范化参数生成稳定键；会话范围由数据库查询及唯一约束限定。"""
    return hashlib.sha256(json.dumps([name, version, arguments], sort_keys=True,
        ensure_ascii=False, allow_nan=False).encode()).hexdigest()


class AnalysisStore:
    def __init__(self, sessions, run_id, version, snapshot):
        self.sessions, self.run_id, self.version = sessions, run_id, version
        self.session_id = uuid5(NAMESPACE_URL, f"{run_id}:analysis")
        self.snapshot = snapshot
        self.limits = snapshot["limits"]
        self.owner_id = None
        self.checkpoint = AgentCheckpoint(self.session_id)

    @asynccontextmanager
    async def transaction(self):
        """开启写事务并核对执行权版本，防止旧执行者提交结果。"""
        async with self.sessions.begin() as session:
            run = await guard(session, self.run_id, self.version)
            self.owner_id = run["owner_id"]
            yield session

    async def state(self, session=None):
        if session is None:
            async with self.sessions() as session:
                return await self.state(session)
        return dict((await session.execute(select(sessions_table).where(
            sessions_table.c.id == self.session_id))).mappings().one())

    async def message(self, session, role, content, turn_id=None, *, message_id=None):
        if role == "event":
            from src.telemetry.transport import record
            def diagnose(value):
                if isinstance(value, dict):
                    if value.get("error_type"):
                        record({"exception.type": value["error_type"], "exception.message": value.get("reason", value.get("message", ""))},
                               run_id=self.run_id, name="agent.event", metadata={"stage": value.get("type")})
                    for item in value.values():
                        diagnose(item)
                elif isinstance(value, list):
                    for item in value:
                        diagnose(item)
            diagnose(content)
        content = business_record(content, trace_id(self.run_id))
        sequence = (await session.execute(select(func.coalesce(func.max(messages.c.sequence), 0)).where(
            messages.c.session_id == self.session_id))).scalar_one() + 1
        await session.execute(insert(messages).values(id=message_id or uuid4(), session_id=self.session_id,
            turn_id=turn_id, sequence=sequence, role=role, content=content, created_at=now()))

    async def record_event(self, content, turn_id=None):
        async with self.transaction() as session:
            await self.message(session, "event", content, turn_id)

    async def open(self):
        """创建分析会话，或恢复原会话；恢复时沿用原预算和截止时间。"""
        stamp = now()
        continuation = self.snapshot.get("conversation", {}).get("parent_run_id")
        seed = await self.checkpoint.seed() if continuation else None
        if continuation and seed is None:
            # 已创建的会话可以从 SQL 账本恢复；未启动的追问不能丢掉上下文后默默重开预算。
            async with self.sessions() as session:
                exists = await session.scalar(select(sessions_table.c.id).where(sessions_table.c.id == self.session_id))
            if exists is None:
                seed = await self.restore_followup_seed(UUID(continuation))
        async with self.transaction() as session:
            created = (await session.execute(insert(sessions_table).values(
                id=self.session_id, run_id=self.run_id, status="running", next_turn=0, resume_count=0,
                no_progress=0, started_at=stamp, deadline_at=stamp + timedelta(seconds=self.limits["deadline_seconds"]),
                plan_state=PlanState().model_dump(mode="json") if self.snapshot.get("architecture") == "plan_execute" else None,
                expires_at=stamp + timedelta(days=self.limits["trace_retention_days"]),
                context_summary=json.dumps(seed.get("memory", {}), ensure_ascii=False) if seed else "",
                evidence=seed["evidence"] if seed else {}, usage={**seed["usage"], "answer_model_calls": 0, "answer_budget_tokens": 0} if seed else {"budget_tokens": 0, "answer_budget_tokens": 0, "input_tokens": 0, "output_tokens": 0,
                                    "unknown_calls": 0, "known_cost_usd": 0, "cost_usd": None,
                                    "budget_cost_usd": 0, "budget_basis": "conservative_estimate"}
            ).on_conflict_do_nothing().returning(sessions_table.c.id))).scalar_one_or_none()
            if created:
                if seed:
                    for message in seed["history"]:
                        await self.message(session, message["role"], message["content"])
                await self.message(session, "user", {"question": self.snapshot["question"]})
            else:
                current = await self.state(session)
                was_paused = current["status"] == "paused"
                if not was_paused and current["resume_count"] >= self.limits.get("max_resumes", 3):
                    raise AgentLimit("max_resumes")
                await session.execute(update(sessions_table).where(sessions_table.c.id == self.session_id).values(
                    status="running", finished_at=None, termination_reason=None,
                    resume_count=current["resume_count"] + int(not was_paused)))
                await session.execute(update(models).where(models.c.session_id == self.session_id,
                    models.c.status == "running").values(status="interrupted", finished_at=stamp,
                                                        retry_class="interrupted", trace_id=trace_id(self.run_id)))
                await session.execute(update(tools).where(tools.c.session_id == self.session_id,
                    tools.c.status == "running", or_(tools.c.execution_version != self.version,
                        tools.c.execution_version.is_(None))).values(status="pending"))
                await self.message(session, "event", {"type": "analysis_resumed"})

    async def restore_followup_seed(self, parent_id):
        """Redis 种子被清理后，从同一账户的持久化对话重建，累计用量绝不归零。"""
        async with self.sessions() as session:
            owner = await session.scalar(select(processing_runs.c.owner_id).where(processing_runs.c.id == self.run_id))
            parent = (await session.execute(select(sessions_table).join(processing_runs,
                processing_runs.c.id == sessions_table.c.run_id).where(processing_runs.c.id == parent_id,
                processing_runs.c.owner_id == owner, processing_runs.c.status.in_(("success", "partial"))
            ))).mappings().one_or_none()
            if parent is None or parent["expires_at"] <= now():
                raise AgentLimit("conversation_expired")
            rows = (await session.execute(select(messages.c.role, messages.c.content).where(
                messages.c.session_id == parent["id"], messages.c.role != "event"
            ).order_by(messages.c.sequence))).mappings().all()
        return {"history": [dict(row) for row in rows], "memory": json.loads(parent["context_summary"] or "{}"),
                "evidence": parent["evidence"], "usage": parent["usage"]}

    async def history(self):
        async with self.sessions() as session:
            rows = (await session.execute(select(messages).where(messages.c.session_id == self.session_id,
                messages.c.role != "event").order_by(messages.c.sequence))).mappings().all()
        return [{"role": r["role"], "content": r["content"]} for r in rows]

    async def context_history(self):
        """只加载 Redis 中的裁剪上下文和 SQL 新增消息；Redis 丢失时从业务记录重建。"""
        saved = await self.checkpoint.load()
        cursor = saved.get("cursor", 0) if saved else 0
        async with self.sessions() as session:
            rows = (await session.execute(select(messages).where(messages.c.session_id == self.session_id,
                messages.c.role != "event", messages.c.sequence > cursor).order_by(messages.c.sequence))).mappings().all()
        history = (saved.get("history", []) if saved else []) + [
            {"role": row["role"], "content": row["content"]} for row in rows]
        memory = saved.get("memory", {}) if saved else json.loads((await self.state())["context_summary"] or "{}")
        return history, memory, rows[-1]["sequence"] if rows else cursor

    async def archive_context(self, kind, value):
        with span("agent.context.archive", run_id=self.run_id) as current:
            current.set_attribute("context.archive.kind", kind)
            value = redact_context(value)
            current.set_attribute("context.archive.bytes", len(json.dumps(value, ensure_ascii=False).encode()))
            async with self.transaction() as session:
                state = await self.state(session)
                if state["expires_at"] <= now():
                    raise AgentLimit("trace_expired")
                field = await self.checkpoint.archive(kind, value, (state["expires_at"] - now()).total_seconds())
                await self.message(session, "event", {"type": "context_archived", "kind": kind,
                    "bytes": len(json.dumps(value, ensure_ascii=False).encode()), "reference": f"{self.session_id}/{field}"})
            return f"{self.session_id}/{field}"

    async def read_context(self, reference, offset, length):
        with span("agent.context.read", run_id=self.run_id) as current:
            if type(offset) is not int or type(length) is not int or not 0 <= offset <= 100000000 or not 1 <= length <= 5000:
                current.set_attribute("context.read.status", "invalid")
                raise ValueError("上下文分页参数无效")
            result = await self._read_context(reference, offset, length, current)
            current.set_attribute("context.read.characters", len(result.get("content", "")))
            return result

    async def _read_context(self, reference, offset, length, current):
        """只回读当前事件、同一账户下的归档；模型无法通过构造引用跨账户访问。"""
        import re
        if not re.fullmatch(r"[0-9a-f-]{36}/(?:tool|history):[0-9a-f]{64}", reference):
            raise ValueError("上下文引用格式无效")
        session_id, field = reference.split("/", 1)
        root = UUID(self.snapshot.get("conversation", {}).get("root_run_id", str(self.run_id)))
        async with self.transaction() as session:
            if (await self.state(session))["expires_at"] <= now():
                raise AgentLimit("trace_expired")
            archived = (await session.execute(select(sessions_table.c.expires_at).join(processing_runs,
                processing_runs.c.id == sessions_table.c.run_id).where(sessions_table.c.id == UUID(session_id),
                processing_runs.c.owner_id == self.owner_id, or_(processing_runs.c.id.in_((root, self.run_id)),
                    processing_runs.c.config_snapshot["analysis"]["conversation"]["root_run_id"].astext == str(root))
            ))).scalar_one_or_none()
            if archived is None:
                current.set_attribute("context.read.status", "denied")
                raise ValueError("上下文引用不存在或不属于当前事件")
            if archived <= now():
                current.set_attribute("context.read.status", "expired")
                return {"expired": True, "message": "历史归档已过保留期，请重新取证，不要补写缺失内容。"}
            value = await AgentCheckpoint(UUID(session_id)).read_archive(field)
            current.set_attribute("context.read.status", "missing" if value is None else "hit")
            await self.message(session, "event", {"type": "context_read", "status": "missing" if value is None else "hit",
                "offset": offset, "length": length, "archive_session_id": session_id})
            if value is None:
                return {"expired": True, "message": "归档缓存已失效；原始对话可从历史记录查看，证据需按需重新读取。"}
        encoded = json.dumps(value, ensure_ascii=False)
        end = min(len(encoded), offset + length)
        return {"reference": reference, "content": encoded[offset:end], "total_chars": len(encoded),
                "next_offset": end if end < len(encoded) else None,
                "notice": "归档回读用于恢复上下文；新增事实引文仍需通过取证工具交付并校验。"}

    async def save_context(self, history, memory, cursor, *, terminal=False, context_stats=None):
        # 共享执行权行锁，暂停/取消或接管不能与旧版本的 Redis 写入交错。
        async with (self.sessions.begin() if terminal else self.transaction()) as session:
            if terminal:
                run = (await session.execute(select(processing_runs).where(
                    processing_runs.c.id == self.run_id).with_for_update())).mappings().one_or_none()
                if run is None or run["execution_version"] != self.version:
                    raise ExecutionLost("终态检查点执行版本已失效")
            state = await self.state(session)
            await self.checkpoint.save(self.version, {"history": history, "memory": memory, "cursor": cursor,
                "context_stats": context_stats or {},
                "state": {key: state[key] for key in ("next_turn", "resume_count", "no_progress", "plan_state", "usage", "deadline_at", "evidence", "status", "final_result")}},
                (state["expires_at"] - now()).total_seconds())

    async def checkpoint_state(self, *, terminal=False):
        if self.snapshot.get("checkpoint_protocol") == "redis_v1":
            saved = await self.checkpoint.load() or {}
            await self.save_context(saved.get("history", []), saved.get("memory", {}), saved.get("cursor", 0),
                                    terminal=terminal, context_stats=saved.get("context_stats"))

    @staticmethod
    def screening_tool_names():
        return {"screen_news", "list_screening"}

    @staticmethod
    def remaining_evidence_tool_names(state):
        """预算吃紧时，保留能补读当前子任务已选证据的工具。"""
        if not state["plan_state"]:
            return set()
        selected = [state["evidence"][key] for key in state["plan_state"]["evidence_ids"]
                    if key in state["evidence"]
                    and state["evidence"][key].get("screening", {}).get("status") == "keep"]
        return {"fetch_news_content", "read_news"} if selected else set()

    def retained_body_excerpt(self, state):
        if self.snapshot.get("screening_protocol") != "relevance_v1":
            return []
        from src.analysis.screening import retained_body_excerpt
        return retained_body_excerpt(state)

    async def investigation_progress(self):
        """从已提交行动恢复最新计划；计划不依赖被压缩掉的模型消息。"""
        state = await self.state()
        if state["plan_state"] is not None:
            result = dict(state["plan_state"])
            if self.snapshot.get("screening_protocol") == "relevance_v1":
                from src.analysis.screening import progress
                result["screening"] = progress(state["evidence"])
            return result
        async with self.sessions() as session:
            actions = (await session.execute(select(messages.c.content).where(
                messages.c.session_id == self.session_id, messages.c.role == "assistant"
            ).order_by(messages.c.sequence.desc()))).scalars().all()
        plan = next((action["plan"] for action in actions if action.get("plan") is not None), [])
        result = {"plan": plan, "open_questions": actions[0].get("open_questions", []) if actions else []}
        if self.snapshot.get("screening_protocol") == "relevance_v1":
            from src.analysis.screening import progress
            result["screening"] = progress(state["evidence"])
        return result

    async def validate_action(self, action, state=None, session=None):
        """业务校验供通用循环调用；持久化前仍在事务内再次检查。"""
        from src.analysis.scope import EXTERNAL_TOOLS, require_external_access
        if any(call.name in EXTERNAL_TOOLS for call in action.tool_calls):
            require_external_access(self)
        if action.final is not None and self.snapshot.get("conclusion_protocol") == "brief_v1":
            from src.reports.conclusion import validate_brief_summary
            validate_brief_summary(action.final)
        if action.final and self.snapshot.get("phase_protocol") == "bounded_v1":
            current = state if state is not None else await self.state(session)
            reviewed = reviewed_findings(current["plan_state"])
            if any(finding.model_dump(mode="json") not in reviewed for finding in action.final.findings):
                from src.analysis.agent.models import CompletionIssue
                raise CompletionIssue("最终发现只可使用已通过独立复核的发现及其逐字引文；其余写入限制。")
        if self.snapshot.get("screening_protocol") == "relevance_v1":
            from src.analysis.screening import validate_action
            validate_action(state if state is not None else await self.state(), action)
        if action.task_result and action.task_result.analysis.visualizations:
            from src.analysis.agent.models import CompletionIssue
            raise CompletionIssue("子任务只提交证据和分析；可视化组件在 final 综合时选择。")
        if action.final and action.final.visualizations:
            from src.analysis.statistics import build_presentation
            if session is None:
                async with self.sessions() as reader:
                    await build_presentation(reader, self.session_id, self.snapshot,
                                             state if state is not None else await self.state(reader), action.final)
            else:
                await build_presentation(session, self.session_id, self.snapshot, state, action.final)

    async def reserve_model(self, turn_id, model, request, reserved, estimated_cost):
        """调用模型前预留预算，并先保存本次调用记录。"""
        call_id = uuid4()
        async with self.transaction() as session:
            state = await self.state(session)
            usage = dict(state["usage"])
            usage.setdefault("answer_budget_tokens", usage["budget_tokens"])
            if "model_calls" not in usage:
                usage["model_calls"] = await session.scalar(select(func.count()).select_from(models).where(
                    models.c.session_id == self.session_id))
            if "answer_model_calls" not in usage:
                usage["answer_model_calls"] = await session.scalar(select(func.count()).select_from(models).where(
                    models.c.session_id == self.session_id))
            if usage["answer_model_calls"] >= self.limits.get("recursion_limit", 48):
                raise AgentLimit("recursion_limit")
            if reserved > remaining_budget(self.limits, usage):
                raise AgentLimit("token_budget")
            if self.limits["cost_budget_usd"] is not None and (
                    usage["budget_cost_usd"] + estimated_cost > self.limits["cost_budget_usd"]):
                raise AgentLimit("cost_budget")
            usage["budget_tokens"] += reserved
            usage["answer_budget_tokens"] += reserved
            usage["budget_cost_usd"] += estimated_cost
            usage["unknown_calls"] += 1
            usage["model_calls"] = usage.get("model_calls", 0) + 1
            usage["answer_model_calls"] += 1
            await session.execute(update(sessions_table).where(sessions_table.c.id == self.session_id).values(usage=usage))
            await session.execute(insert(models).values(id=call_id, session_id=self.session_id, turn_id=turn_id,
                execution_version=self.version, model=model, status="running", request=request, trace_id=trace_id(self.run_id),
                usage={"reserved_cost_usd": estimated_cost},
                reserved_tokens=reserved, started_at=now()))
            await self.message(session, "event", {"type": "model_start", "model_call_id": str(call_id)}, turn_id)
        return call_id

    async def model_result(self, call_id, *, response, usage, status, duration_ms, error_type=None):
        """保存模型业务响应、重试类别与 Trace 关联；按实际用量结算预算。"""
        async with self.transaction() as session:
            state = await self.state(session)
            totals = dict(state["usage"])
            totals.setdefault("answer_budget_tokens", totals["budget_tokens"])
            call = (await session.execute(select(models).where(models.c.id == call_id))).mappings().one()
            if call["status"] != "running":
                if call["status"] == status and call["response"] == response:
                    return
                raise ToolCallConflict("已结束的模型调用不能重复结算或改写")
            prompt, completion = usage.get("prompt_tokens"), usage.get("completion_tokens")
            known = type(prompt) is int and prompt >= 0 and type(completion) is int and completion >= 0
            prices = self.limits["input_price_per_million"], self.limits["output_price_per_million"]
            if known:
                totals["budget_tokens"] += prompt + completion - call["reserved_tokens"]
                totals["answer_budget_tokens"] += prompt + completion - call["reserved_tokens"]
                totals["input_tokens"] += prompt
                totals["output_tokens"] += completion
                totals["unknown_calls"] -= 1
                if all(p is not None for p in prices):
                    cost = (prompt * prices[0] + completion * prices[1]) / 1000000
                    totals["known_cost_usd"] += cost
                    totals["budget_cost_usd"] += cost - call["usage"].get("reserved_cost_usd", 0)
            totals["cost_usd"] = (totals["known_cost_usd"] if not totals["unknown_calls"] and not totals.get("external_cost_unknown")
                                   and all(p is not None for p in prices) else None)
            await session.execute(update(sessions_table).where(sessions_table.c.id == self.session_id).values(usage=totals))
            await session.execute(update(models).where(models.c.id == call_id).values(status=status,
                response=response, usage={**{key: value for key, value in usage.items() if key not in ("http_status", "duration_ms")}, "basis": "actual" if known else "unknown"},
                finished_at=now(), retry_class=retry_class(error_type, status, usage), trace_id=trace_id(self.run_id)))
            await self.message(session, "event", {"type": "model_end", "model_call_id": str(call_id),
                                                   "status": status}, call["turn_id"])

    async def decision(self, turn_id, call_id, action, *, tool_versions=None):
        """原子保存行动及待执行工具；相同决定重放时不重复推进或写入消息。"""
        content = action.model_dump(mode="json")
        message_id = uuid5(call_id, "decision")
        versions = tool_versions or {}
        async with self.transaction() as session:
            state = await self.state(session)
            saved = (await session.execute(select(messages).where(messages.c.session_id == self.session_id,
                messages.c.turn_id == turn_id, messages.c.role == "assistant"))).mappings().one_or_none()
            if saved is not None:
                if saved["id"] != message_id or saved["content"] != content:
                    raise ToolCallConflict("同一轮决定已存在，不能替换内容或模型调用")
                saved_versions = (await session.execute(select(tools.c.name, tools.c.tool_version).where(
                    tools.c.session_id == self.session_id, tools.c.turn_id == turn_id))).all()
                if any(version != versions.get(name, "1") for name, version in saved_versions):
                    raise ToolCallConflict("已保存的工具调用不能更换版本")
                return False
            model = (await session.execute(select(models).where(models.c.id == call_id,
                models.c.session_id == self.session_id, models.c.turn_id == turn_id))).mappings().one()
            if turn_id != uuid5(self.session_id, f"turn:{state['next_turn']}") or model["status"] != "success":
                raise ToolCallConflict("只能提交当前轮已保存的成功模型响应")
            await self.validate_action(action, state, session)
            plan = None
            if state["plan_state"] is not None:
                unfinished = (await session.execute(select(tools.c.id).where(
                    tools.c.session_id == self.session_id, tools.c.status.in_(("pending", "running"))).limit(1))).scalar_one_or_none()
                if unfinished is not None:
                    raise ToolCallConflict("当前工具尚未提交，不能推进计划阶段")
                plan = PlanManager.advance(PlanState.model_validate(state["plan_state"]), action,
                                           state["evidence"], self.limits)
                closing = model["request"].get("payload", {}).get("progress", {}).get("closing", False)
                if (self.snapshot.get("phase_protocol") == "bounded_v1" and closing and action.task_result
                        and action.task_result.blocked_reason and action.task_result.analysis.findings):
                    # 取证收尾时，部分发现仍需复核，缺口保留在计划限制中。
                    task = next(task for task in plan.tasks if task.id == action.task_result.task_id)
                    task.status, plan.phase, plan.active_task_id = "running", "reflecting", task.id
                if self.snapshot.get("phase_protocol") == "bounded_v1" and action.reflection:
                    from src.analysis.agent.models import Finding
                    plan.reviewed_results[action.reflection.task_id] = [
                        Finding.model_validate_json(json.dumps(finding), strict=True)
                        for finding in supported_findings(model["response"], state["plan_state"])]
                if self.snapshot.get("phase_protocol") == "bounded_v1" and plan.phase in ("executing", "replanning"):
                    remaining = remaining_budget(self.limits, state["usage"])
                    reserve = closing_reserve(self.snapshot)
                    switched = plan.active_task_id != state["plan_state"]["active_task_id"]
                    if (action.reflection or action.task_result) and (switched or plan.phase == "replanning") and (
                            remaining <= reserve or self.limits["max_turns"] - state["next_turn"] <= 3):
                        for task in plan.tasks:
                            if task.status != "completed":
                                task.status = "blocked"
                        plan.limitations.append("剩余预算或轮数仅够综合，其他子任务未完成。")
                        plan.phase, plan.active_task_id = "synthesis", None
            await self.message(session, "assistant", content, turn_id, message_id=message_id)
            for position, tool in enumerate(action.tool_calls):
                arguments = tool.arguments
                tool_version = versions.get(tool.name, "1")
                await session.execute(insert(tools).values(
                    id=uuid5(turn_id, str(position)), session_id=self.session_id, turn_id=turn_id, trace_id=trace_id(self.run_id),
                    model_call_id=call_id, position=position, name=tool.name, tool_version=tool_version,
                    task_id=plan.active_task_id if plan else None,
                    arguments=arguments, idempotency_key=key_for(tool.name, arguments, tool_version),
                    status="pending", attempts=0, reused=0))
            await session.execute(update(sessions_table).where(sessions_table.c.id == self.session_id).values(
                next_turn=state["next_turn"] + 1,
                no_progress=0 if plan and plan.active_task_id != state["plan_state"]["active_task_id"] else state["no_progress"],
                plan_state=plan.model_dump(mode="json") if plan else None,
                final_result=action.final.model_dump(mode="json") if action.final else None))
            if plan:
                await self.message(session, "event", {"type": "plan_checkpoint", "plan": plan.model_dump(mode="json")}, turn_id)
            return True

    async def pending_tools(self):
        async with self.sessions() as session:
            return [dict(r) for r in (await session.execute(select(tools).where(tools.c.session_id == self.session_id,
                tools.c.status.in_(("pending", "running"))).order_by(tools.c.turn_id, tools.c.position))).mappings()]

    async def replan_stalled(self):
        """工具整轮无进展时由服务器请求重规划，不把停滞任务误判为完成。"""
        from src.analysis.agent.models import AgentAction
        if self.snapshot.get("phase_protocol") == "bounded_v1":
            return  # 新协议在执行阶段收窄为提交结果，仍经过独立复核。
        async with self.transaction() as session:
            state = await self.state(session)
            if (state["plan_state"] is None or state["plan_state"]["phase"] != "executing"
                    or state["no_progress"] < self.limits.get("no_progress_limit", 3)):
                return
            plan = PlanManager.advance(PlanState.model_validate(state["plan_state"]),
                AgentAction(replan_reason="连续重复工具调用且没有新证据"), state["evidence"], self.limits)
            await session.execute(update(sessions_table).where(sessions_table.c.id == self.session_id).values(
                plan_state=plan.model_dump(mode="json"), no_progress=0))
            await self.message(session, "event", {"type": "plan_checkpoint", "plan": plan.model_dump(mode="json")})

    async def model_attempts(self, turn_id):
        async with self.sessions() as session:
            return [dict(r) for r in (await session.execute(select(models).where(models.c.session_id == self.session_id,
                models.c.turn_id == turn_id).order_by(models.c.started_at))).mappings()]

    async def context_summary(self, summary):
        async with self.transaction() as session:
            await session.execute(update(sessions_table).where(sessions_table.c.id == self.session_id).values(
                context_summary=summary))

    async def collection_revision(self):
        """补采提交后改变查询缓存范围；旧结果保留在审计记录中。"""
        if self.snapshot.get("collection") is not None:
            from src.analysis.candidate_cache import CACHE_UNAVAILABLE, CandidateCache
            try:
                revision = await CandidateCache(self.session_id).revision()
            except CACHE_UNAVAILABLE:
                revision = "cache_unavailable"
            state = await self.state()
            snapshots = {key: value.get("library_snapshot") or value.get("snapshot")
                         for key, value in state["evidence"].items()
                         if value.get("library_snapshot") or value.get("snapshot")}
            return revision + ":" + key_for("snapshots", snapshots)
        async with self.sessions() as session:
            return str((await session.execute(select(func.count()).select_from(processing_runs).where(
                processing_runs.c.config_snapshot["kind"].astext == "agent_collection",
                processing_runs.c.config_snapshot["parent_run_id"].astext == str(self.run_id)))).scalar_one())

    async def start_tool(self, call, canonical, *, previous_attempt_id=None, cache_scope=None):
        """按幂等键原子领取；并发调用等待结果，重试及恢复使用新令牌隔离旧提交。"""
        async with self.transaction() as session:
            from src.analysis.scope import EXTERNAL_TOOLS, require_external_access
            if call["name"] in EXTERNAL_TOOLS:
                require_external_access(self)
            row = (await session.execute(select(tools).where(tools.c.id == call["id"],
                tools.c.session_id == self.session_id))).mappings().one()
            if row["name"] != call["name"] or row["arguments"] != call["arguments"]:
                raise ToolCallConflict("同一工具调用 ID 不能更换工具或参数")
            state = await self.state(session)
            if state["plan_state"] is not None:
                plan = PlanState.model_validate(state["plan_state"])
                task = PlanManager.active(plan)
                completed = {t.id for t in plan.tasks if t.status == "completed"}
                if (plan.phase != "executing" or task is None or task.status != "running"
                        or row["task_id"] != task.id or not set(task.depends_on) <= completed):
                    raise ToolCallConflict("工具不属于当前可执行的 DAG 子任务")
            if self.snapshot.get("screening_protocol") == "relevance_v1":
                from src.analysis.screening import validate_tool
                validate_tool(state, row["name"], canonical)
            key = key_for(row["name"], canonical, row["tool_version"] if cache_scope is None
                          else row["tool_version"] + ":data:" + cache_scope)
            if row["status"] in ("success", "failed"):
                return ToolClaim(state="completed", idempotency_key=row["idempotency_key"],
                                 attempts=row["attempts"], result=row["result"])
            active = (await session.execute(select(tools).where(tools.c.session_id == self.session_id,
                tools.c.idempotency_key == key, tools.c.status == "running"))).mappings().one_or_none()
            if active is not None:
                if active["execution_version"] == self.version:
                    if active["id"] != call["id"] or previous_attempt_id is None:
                        raise ToolCallBusy("同一逻辑工具操作已有执行者")
                    if active["attempt_id"] != previous_attempt_id:
                        raise ExecutionLost("工具重试令牌已失效")
                elif active["id"] != call["id"]:
                    # 整体任务执行权已由 guard 核对，新执行者可收回旧版本的运行占位。
                    await session.execute(update(tools).where(tools.c.id == active["id"]).values(status="pending"))
            prior = (await session.execute(select(tools.c.result).where(tools.c.session_id == self.session_id,
                tools.c.idempotency_key == key, tools.c.status == "success", tools.c.id != call["id"])
                .order_by(tools.c.finished_at).limit(1))).scalar_one_or_none()
            attempts = row["attempts"] + (prior is None)
            exhausted = prior is None and attempts > self.limits["tool_retries"] + 1
            if exhausted:
                attempts = row["attempts"]
            attempt_id = uuid4()
            await session.execute(update(tools).where(tools.c.id == call["id"]).values(
                status="running", idempotency_key=key, started_at=now(), attempts=attempts,
                execution_version=self.version, attempt_id=attempt_id))
            await self.message(session, "event", {"type": "tool_start", "tool_call_id": str(call["id"]),
                "tool": call["name"], "tool_version": row["tool_version"], "idempotency_key": key,
                "attempt": attempts, "reused": prior is not None}, call["turn_id"])
            return ToolClaim(state="cached" if prior is not None else "exhausted" if exhausted else "execute", idempotency_key=key,
                             attempts=attempts, attempt_id=attempt_id, result=prior)

    async def tool_result(self, call, result, *, duration_ms, reused=False, error_type=None, attempt_id=None):
        """原子保存结果与回填；重复提交不增加消息，过期令牌及结果改写被拒绝。"""
        if error_type:
            public = error_info(classify_failure(error_type, "tool", result.get("http_status")))
            result = {**{k:v for k,v in result.items() if k not in ("error", "message", "error_type", "http_status", "error_reason")}, "error": "tool_failed", "message": "工具调用未完成，可重试或调整调查计划",
                      "public_error": public.model_dump(mode="json"),
                      "retryable": bool(result.get("retryable")), "trace_id": trace_id(self.run_id)}
        result = business_record(result, trace_id(self.run_id))
        async with self.transaction() as session:
            row = (await session.execute(select(tools).where(tools.c.id == call["id"],
                tools.c.session_id == self.session_id))).mappings().one()
            if row["name"] != call["name"] or row["arguments"] != call["arguments"]:
                raise ToolCallConflict("同一工具调用 ID 不能更换工具或参数")
            if row["status"] in ("success", "failed"):
                if row["attempt_id"] != attempt_id or row["execution_version"] != self.version:
                    raise ExecutionLost("工具执行令牌已失效")
                if row["result"] != result or (row["status"] == "failed") != bool(error_type):
                    raise ToolCallConflict("已提交的工具结果不能被改写")
                return False
            if row["status"] == "running":
                if (row["execution_version"] != self.version or attempt_id is None
                        or row["attempt_id"] != attempt_id):
                    raise ExecutionLost("工具执行令牌已失效")
            elif not error_type:
                raise ToolCallConflict("成功结果必须来自已领取的工具调用")
            state = await self.state(session)
            evidence = dict(state["evidence"])
            plan = PlanState.model_validate(state["plan_state"]) if state["plan_state"] is not None else None
            if not error_type:
                for item in evidence_items(result):
                    item_id = str(item["news_item_id"])
                    texts = [item[k] for k in ("title", "source_excerpt", "content") if item.get(k)]
                    saved = evidence.get(item_id, {"title": item.get("title", ""), "url": item["url"], "texts": []})
                    saved["texts"] = list(dict.fromkeys([*saved["texts"], *texts]))
                    if self.snapshot.get("screening_protocol") == "relevance_v1":
                        from src.analysis.screening import CANDIDATE_TOOLS, delivered_candidate
                        if call["name"] in CANDIDATE_TOOLS:
                            delivered_candidate(saved, item)
                    evidence[item_id] = saved
                    if plan and item_id not in plan.evidence_ids:
                        plan.evidence_ids.append(item_id)
            await session.execute(update(sessions_table).where(sessions_table.c.id == self.session_id).values(
                evidence=evidence, plan_state=plan.model_dump(mode="json") if plan else None))
            await session.execute(update(tools).where(tools.c.id == call["id"]).values(
                status="failed" if error_type else "success", result=result, reused=int(reused),
                finished_at=now(), trace_id=trace_id(self.run_id),
                attempt_id=attempt_id, execution_version=self.version))
            await self.message(session, "tool", {"tool_call_id": str(call["id"]), "name": call["name"],
                "arguments": call["arguments"],
                "tool_version": row["tool_version"], "idempotency_key": row["idempotency_key"],
                "result": result, "reused": reused}, call["turn_id"])
            return True

    async def complete_tool_turn(self, turn_id):
        """按整轮的调用与结果识别连续重复；完成标记与计数原子保存，恢复不重复计数。"""
        async with self.transaction() as session:
            completed = (await session.execute(select(messages.c.content).where(
                messages.c.session_id == self.session_id, messages.c.role == "event",
                messages.c.content["type"].astext == "tool_turn_completed"
            ).order_by(messages.c.sequence.desc()).limit(1))).scalar_one_or_none()
            if completed and completed["turn_id"] == str(turn_id):
                return
            rows = (await session.execute(select(tools).where(tools.c.session_id == self.session_id,
                tools.c.turn_id == turn_id).order_by(tools.c.position))).mappings().all()
            if not rows or any(row["status"] not in ("success", "failed") for row in rows):
                return
            signature = key_for("tool_turn", [{"name": row["name"], "arguments_key": row["idempotency_key"],
                "task_id": row["task_id"], "result": row["result"]} for row in rows])
            state = await self.state(session)
            repeated = state["no_progress"] + 1 if completed and completed["signature"] == signature else 0
            gains = {}
            if self.snapshot.get("phase_protocol") == "bounded_v1":
                # 比较当前子任务持久化的证据与筛选取舍，不以查询措辞和返回顺序判断增量。
                entries = state["evidence"]
                ids = state["plan_state"]["evidence_ids"]
                samples = {i: entries[i].get("screening", {}).get("status") for i in ids if i in entries}
                excerpts = {i: sorted({t for t in entries[i]["texts"] if t and
                                  not any(t != other and t in other for other in entries[i]["texts"])})
                            for i in ids if i in entries}
                task = state["plan_state"]["active_task_id"]
                gains = {"task_id": task, "samples": key_for("samples", samples), "texts": key_for("texts", excerpts),
                         "keep_count": sum(status == "keep" for status in samples.values())}
                previous = completed.get("evidence_progress") if completed else None
                repeated = state["no_progress"] + 1 if previous == gains else 0
            await session.execute(update(sessions_table).where(sessions_table.c.id == self.session_id).values(
                no_progress=repeated))
            await self.message(session, "event", {"type": "tool_turn_completed", "turn_id": str(turn_id),
                "signature": signature, "repeated_rounds": repeated, "evidence_progress": gains}, turn_id)

    async def finish(self, status, reason):
        """核对执行权后，同步提交分析会话和任务的最终状态。"""
        async with self.transaction() as session:
            state = await self.state(session)
            presentation = None
            ids = set()
            report_topics = {}
            if (status == "partial" and not state["final_result"] and reason in ("token_budget", "context_budget", "max_turns", "recursion_limit")
                    and self.snapshot.get("phase_protocol") == "bounded_v1"):
                from src.analysis.agent.models import Analysis
                from src.analysis.screening import progress
                plan = state["plan_state"]
                evidence = state["evidence"]
                findings = []
                if not progress(evidence)["pending"]:
                    findings = [finding for finding in reviewed_findings(plan) if all(
                        evidence.get(c["news_item_id"], {}).get("screening", {}).get("status") == "keep"
                        for c in finding["citations"])]
                if findings:
                    limit = "轮数上限" if reason in ("max_turns", "recursion_limit") else "模型预算上限"
                    final = Analysis(
                        summary=f"结论：已核实的发现见详细分析。\n依据：以下发现已逐条复核。\n待确认：受{limit}限制，调查未完成。",
                        findings=findings[:30], limitations=[f"达到{limit}，仅展示已通过复核的发现。",
                            *plan["limitations"][:9], *plan["open_questions"][:10]])
                    state["final_result"] = final.model_dump(mode="json")
                    await session.execute(update(sessions_table).where(sessions_table.c.id == self.session_id).values(
                        final_result=state["final_result"]))
            if (status in ("success", "partial") and state["final_result"]
                    and self.snapshot.get("presentation_protocol") == "evidence_views_v1"):
                from src.analysis.agent.models import AgentAction
                final = AgentAction(final=state["final_result"])
                await self.validate_action(final, state, session)
                from src.analysis.statistics import build_presentation
                presentation = await build_presentation(session, self.session_id, self.snapshot, state, final.final)
            if status in ("success", "partial") and state["final_result"]:
                # 最终分析与引用资讯的元数据在同一事务提交，引用片段独立保留。
                from src.news.models import NewsItem
                from src.workflow.filter import FilterOutcome
                from src.news.persistence import save_collected_news
                ids = {str(c["news_item_id"]) for finding in state["final_result"]["findings"] for c in finding["citations"]}
                if presentation:
                    ids.update(item["news_item_id"] for dataset in presentation["datasets"] for item in dataset["provenance"])
                from src.reports.overview import agent_topics, topic_id
                from src.news.identity import item_identity
                categories = agent_topics(state["final_result"])
                report_topics = {topic_id(k):{"title":k,"ids":sorted(v)} for k,v in categories.items()}
                snapshots = [NewsItem.model_validate(item["snapshot"]) for key, item in state["evidence"].items()
                             if key in ids and item.get("snapshot")]
                if snapshots:
                    await save_collected_news(session, self.run_id, now(), snapshots, snapshots,
                        [FilterOutcome(index=i, status="kept", reason="最终分析引用保留",
                            tags=[topic for topic,keys in categories.items() if str(item_identity(item,self.owner_id)) in keys])
                         for i,item in enumerate(snapshots)])
                    from src.db.tables import collection_observations
                    for key, item in state["evidence"].items():
                        body_hash = (item.get("snapshot") or {}).get("content_hash")
                        if key in ids and body_hash:
                            await session.execute(update(collection_observations).where(
                                collection_observations.c.run_id == self.run_id,
                                collection_observations.c.news_item_id == key).values(content_hash=body_hash))
            stamp = now()
            await session.execute(update(sessions_table).where(sessions_table.c.id == self.session_id).values(
                status=status, termination_reason=reason, finished_at=stamp))
            await session.execute(update(processing_runs).where(processing_runs.c.id == self.run_id).values(
                status=status, finished_at=stamp, collected_at=stamp if status in ("success", "partial") else None,
                summary={"analysis_session_id": str(self.session_id),
                         "report_ids":sorted(ids),"report_topics":report_topics,
                         "turns": state["next_turn"],
                         "termination_reason": reason, "usage": state["usage"], "presentation": presentation,
                         "report_sources": {key:(item.get("snapshot") or item.get("library_snapshot") or {}).get("source") or item.get("screening_input",{}).get("source_id") or "库内资料"
                                            for key,item in state["evidence"].items() if key in ids},
                         "sources": [{"news_item_id": key, "title": item["title"], "url": item["url"]}
                                     for key, item in state["evidence"].items()
                                     if key in ids]}))
            from src.notifications.service import queue_terminal_notification
            await queue_terminal_notification(session, self.run_id)
            await self.message(session, "event", {"type": "analysis_end", "status": status, "reason": reason})
        current = trace.get_current_span()
        if status == "failed":
            current.set_attribute("error.type", "AnalysisFailed")
            current.set_status(trace.StatusCode.ERROR)

    async def retain_candidate_evidence(self, items, *, library_ids=(), origin="collected",
                                        content_request_key=None, content_result=None):
        """数据库仅冻结元数据；完整正文按不可变批次保存在会话缓存。"""
        from src.analysis.candidate_cache import CACHE_UNAVAILABLE, CandidateCache, CandidateBatch
        from src.news.identity import item_identity
        snapshots = {}
        cache = CandidateCache(self.session_id, ttl=max(86400, self.limits.get("deadline_seconds", 0)))
        for item in items:
            key = str(item_identity(item, self.owner_id))
            snapshot = item.model_dump(mode="json", exclude={"content"}, exclude_none=True, exclude_defaults=True)
            if item.content.strip():
                cache_key = "body:" + key_for("content", item.model_dump(mode="json"))
                try:
                    await cache.put(cache_key, CandidateBatch(items=[item], output={}))
                except CACHE_UNAVAILABLE:
                    # 候选缓存不可用时仍保留元数据快照，正文可继续由用户正文缓存补取。
                    pass
                else:
                    snapshot["cache_key"] = cache_key
                    snapshot["content_hash"] = hashlib.sha256(" ".join(item.content.split()).encode()).hexdigest()
            snapshots[key] = snapshot
        async with self.transaction() as session:
            state = await self.state(session)
            evidence = dict(state["evidence"])
            for item in items:
                key = str(item_identity(item, self.owner_id))
                saved = dict(evidence.get(key, {"title": item.title, "url": str(item.url), "texts": []}))
                # Redis 补齐正文后只保存引用；缓存过期需重新补取正文。
                fills_empty = content_request_key and item.content.strip() and not any(
                    (saved.get(field) or {}).get("cache_key")
                    for field in ("library_snapshot", "snapshot"))
                if key in library_ids:
                    # 检索库内资讯只冻结读取内容；不生成采集观察，也不覆盖本轮真实采集快照。
                    saved["library_snapshot"] = snapshots[key]
                elif origin == "collected" or fills_empty or (not saved.get("snapshot") and
                        (origin == "candidate" or not saved.get("library_snapshot"))):
                    saved["snapshot"] = snapshots[key]
                    saved.pop("library_snapshot", None)
                if content_request_key is not None:
                    saved["content_fetch_results"] = {**saved.get("content_fetch_results", {}),
                                                     content_request_key: content_result}
                evidence[key] = saved
            await session.execute(update(sessions_table).where(sessions_table.c.id == self.session_id).values(evidence=evidence))

    async def mark_external_cost_unknown(self):
        """外部按次计费缺少实际账单时，不把模型费用误报为整次调查总费用。"""
        async with self.transaction() as session:
            state = await self.state(session)
            usage = {**state["usage"], "external_cost_unknown": True, "cost_usd": None}
            await session.execute(update(sessions_table).where(sessions_table.c.id == self.session_id).values(usage=usage))


async def purge_expired_traces(sessions):
    """Agent 启动时清理到期追踪数据，保留最终分析结果和累计用量。"""
    expired = select(sessions_table.c.id).where(sessions_table.c.expires_at <= now())
    async with sessions.begin() as session:
        for table in (tools, models, messages):
            await session.execute(delete(table).where(table.c.session_id.in_(expired)))
        await session.execute(update(sessions_table).where(sessions_table.c.id.in_(expired)).values(
            evidence={}, context_summary="", plan_state=None))
