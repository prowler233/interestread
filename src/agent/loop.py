"""可持久化的模型与工具循环：模型决定行动，执行已校验工具，再将结果交回模型；不依赖 HTTP 或 Celery 入口。"""
import asyncio
import json
import logging
import math
from time import perf_counter
from uuid import uuid5

from pydantic import ValidationError
from src.ai_client import ModelReply, strict_schema
from src.agent.retry import classify_error, retry_delay
from src.agent.context import compact_context
from src.agent.planning import PlanManager, PlanState
from src.agent.phases import closing_reserve, decode_action, phase_output, reviewed_findings
from src.agent.tools import ToolRegistry
from src.agent.hooks import HookBlocked, HookContext, HookError, HookEvent, HookRegistry
from src.agent.models import (AgentAction, AgentLimit, CompletionIssue, ModelAttemptsExhausted, ToolExecutionContext, ToolCallBusy, ToolCallConflict,
                              ToolVersionMismatch)
from src.db.database import ExecutionLost, now
from src.tracing import current_span_id, log_event, span

logger = logging.getLogger(__name__)


def validate_citations(action, evidence):
    if action.final is None:
        return
    for finding in action.final.findings:
        for citation in finding.citations:
            source = evidence.get(str(citation.news_item_id))
            if not source or not citation.quote.strip() or not any(citation.quote in t for t in source["texts"]):
                raise ValueError("引用必须逐字来自实际工具返回的资讯")


def bounded_result(value, max_chars, on_truncate=None):
    encoded = json.dumps(value, ensure_ascii=False)
    if len(encoded) <= max_chars:
        return value
    # 保留有效 JSON 结构和资讯标识，避免直接截断已序列化的 JSON 字符串。
    def clip(item, length, count):
        if isinstance(item, str):
            return item[:length]
        if isinstance(item, list):
            return [clip(v, length, count) for v in item[:count]]
        if isinstance(item, dict):
            return {k: (v if k in ("news_item_id", "url") else clip(v, length, count)) for k, v in item.items()}
        return item
    for size, count in ((1000, 10), (400, 10), (100, 10), (100, 5), (100, 1)):
        clipped = {**clip(value, size, count), "truncated": True}
        if on_truncate:
            on_truncate(value, clipped)
        if len(json.dumps(clipped, ensure_ascii=False)) <= max_chars:
            return clipped
    return {"truncated": True, "message": "结果过长，请减少 limit 或 length 后重试"}


class AgentLoop:
    def __init__(self, store, client, tools, check_active, *, secrets=(), hooks=None):
        self.store, self.client, self.tools, self.check_active = store, client, tools, check_active
        self.settings = store.limits
        self.action_model = tools.action_model()
        self.phased = store.snapshot.get("phase_protocol") == "bounded_v1"
        self.report_output = (store.snapshot.get("presentation_protocol") == "evidence_views_v1"
                              or bool(store.snapshot.get("semantic_v1")))
        self.secrets = tuple(s for s in secrets if s)
        self.hooks = hooks if hooks is not None else HookRegistry(timeout=self.settings.get("hook_timeout", 5))

    def scrub(self, value):
        if isinstance(value, str):
            for secret in self.secrets:
                value = value.replace(secret, "[REDACTED]")
            return value
        if isinstance(value, dict):
            return {k: self.scrub(v) for k, v in value.items()}
        if isinstance(value, list):
            return [self.scrub(v) for v in value]
        return value

    async def check(self):
        """检查执行权、用户取消状态、追踪数据保留期限和整体截止时间。"""
        await self.check_active()
        state = await self.store.state()
        if state["expires_at"] <= now():
            raise AgentLimit("trace_expired")
        if state["deadline_at"] <= now():
            raise AgentLimit("deadline")
        return state

    async def emit(self, name, data, *, turn_id=None, model_call_id=None, tool_call_id=None,
                   attempt=0, key="", active=True):
        """向扩展钩子发送脱敏副本，并在运行期间检查任务控制状态。"""
        if not self.hooks.has_handlers(name):
            return
        context = HookContext(run_id=self.store.run_id, analysis_session_id=self.store.session_id,
                              execution_version=self.store.version, turn_id=turn_id,
                              model_call_id=model_call_id, tool_call_id=tool_call_id, attempt=attempt)
        event = HookEvent(name=name, context=context, data=self.scrub(data), key=key)
        try:
            issues = await self.hooks.emit(event, check_active=self.check if active else None,
                                          propagate=(ExecutionLost, AgentLimit))
        except HookError as exc:
            await self.record_hook_issue(event, exc.issue, active=active)
            raise
        for issue in issues:
            await self.record_hook_issue(event, issue, active=active)

    async def record_hook_issue(self, event, issue, *, active):
        payload = self.scrub({"type": "hook_error", "event_id": str(event.event_id), **issue.model_dump(mode="json"),
                              "run_id": str(self.store.run_id), "analysis_session_id": str(self.store.session_id)})
        log_event(logger, logging.WARNING, "hook_error", run_id=self.store.run_id,
                  event_id=str(event.event_id), hook=event.name, error_type=issue.error_type)
        if active:
            try:
                await self.store.record_event(payload, event.context.turn_id)
            except (ExecutionLost, AgentLimit, asyncio.CancelledError):
                raise
            except Exception:
                log_event(logger, logging.WARNING, "hook_error_journal_failed", run_id=self.store.run_id,
                          event_id=str(event.event_id))

    async def finish(self, status, reason):
        with span("agent.finish"):
            await self.store.finish(status, reason)
        if status in ("success", "partial") and self.store.snapshot.get("collection") is not None:
            from src.db.candidate_cache import CandidateCache
            try:
                await CandidateCache(self.store.session_id).clear()
            except Exception:
                log_event(logger, logging.WARNING, "candidate_cleanup_failed", run_id=self.store.run_id)
        # 观察钩子在终态事务提交后执行，其异常不能改写已提交的业务结果。
        await self.emit("agent_end", {"status": status, "reason": reason}, active=False)

    async def wait_retry(self, kind, attempt, *, hint=0, **metadata):
        """将重试原因与等待时间入库，并在等待期间响应取消、失权和总时限。"""
        state = await self.check()
        delay = retry_delay(attempt, self.settings, hint)
        if delay >= (state["deadline_at"] - now()).total_seconds():
            raise AgentLimit("deadline")
        await self.store.record_event({"type": "retry_scheduled", "kind": kind,
            "attempt": attempt, "delay_seconds": delay, **metadata})
        remaining = delay
        while remaining > 0:
            await asyncio.sleep(min(0.25, remaining))
            remaining -= 0.25
            await self.check()

    async def validate_completion(self, action):
        state = await self.store.state()
        validator = getattr(self.store, "validate_action", None)
        if validator is not None:
            await validator(action, state)
        if state["plan_state"] is not None:
            PlanManager.advance(PlanState.model_validate(state["plan_state"]), action, state["evidence"], self.settings)
            return
        if any((action.proposal, action.task_result, action.reflection, action.replan_reason)):
            raise CompletionIssue("当前会话未启用 DAG 计划协议")
        validate_citations(action, state["evidence"])
        if action.final is None:
            return
        progress = await self.store.investigation_progress()
        plan = action.plan if action.plan is not None else progress["plan"]
        statuses = [item.status if hasattr(item, "status") else item["status"] for item in plan]
        if "pending" in statuses or "in_progress" in statuses:
            raise CompletionIssue("调查计划仍有未完成步骤，请继续执行或将无法完成的步骤标记 blocked")
        if (action.open_questions or "blocked" in statuses) and not action.final.limitations:
            raise CompletionIssue("存在待核实问题或受阻步骤，最终分析必须说明限制")

    async def final_status(self, analysis):
        progress = await self.store.investigation_progress()
        if "phase" in progress:
            incomplete = progress["limitations"] or progress["open_questions"] or any(task["status"] != "completed" for task in progress["tasks"])
            return "success" if analysis["findings"] and not incomplete else "partial"
        incomplete = progress["open_questions"] or any(item["status"] != "completed" for item in progress["plan"])
        return "success" if analysis["findings"] and not incomplete else "partial"

    def system_prompt(self, state):
        """仅从持久化快照选择当前阶段指令，恢复时不读取提示词文件。"""
        common = self.store.snapshot["prompt"]
        phases = self.store.snapshot.get("phase_prompts")
        if phases is None or state["plan_state"] is None:
            return common
        phase = state["plan_state"]["phase"]
        if self.phased and phase != "executing":
            common = self.store.snapshot.get("phase_common", common)
        return common + "\n\n" + phases[phase]

    async def build_payload(self, state, reduction=1, *, close_now=False, compact_tools=False):
        payload = {"question": self.store.snapshot["question"], "tools": self.tools.declarations(),
            "investigation": await self.store.investigation_progress(),
            "turns_remaining": self.settings["max_turns"] - state["next_turn"],
            "progress": {"repeated_rounds": state["no_progress"], "instruction":
                "请基于证据结束调查并说明限制" if state["no_progress"] >= self.settings.get("no_progress_limit", 3)
                else "根据已有结果选择下一步，避免连续重复相同调用"}}
        if state["plan_state"] is not None:
            # 阶段行为由快照中的提示词说明；此处仅传递服务器确定的执行状态。
            payload["orchestration"] = {"phase": state["plan_state"]["phase"]}
        if self.phased:
            phase = state["plan_state"]["phase"]
            remaining = self.settings["token_budget"] - state["usage"]["budget_tokens"]
            # 给提交子任务、独立复核、综合各留一次响应及短输入空间。
            reserve = closing_reserve(self.store.snapshot)
            pending = payload["investigation"].get("screening", {}).get("pending", 0)
            for task in payload["investigation"]["tasks"]:
                # 已完成复核只携带已审查发现与限制，无需反复传递历次检查的全文。
                if task["status"] == "completed":
                    task.pop("reviews", None)
            close_reason = None
            if phase == "executing" and not pending:
                if close_now or remaining <= reserve:
                    close_reason = "token_budget"
                elif payload["turns_remaining"] <= 3:
                    close_reason = "max_turns"
                elif state["no_progress"] >= self.settings.get("no_progress_limit", 3):
                    close_reason = "no_new_evidence"
            closing = close_reason is not None
            allowed = self.tools
            if pending and phase == "executing":
                allowed = ToolRegistry(t for t in self.tools.tools.values() if t.name in self.store.screening_tool_names())
            elif compact_tools:
                names = self.store.remaining_evidence_tool_names(state)
                allowed = ToolRegistry(t for t in self.tools.tools.values() if t.name in names)
            self.action_model = phase_output(phase, allowed, report=self.report_output, closing=closing, screening=bool(pending))
            if phase in ("planning", "replanning"):
                payload["available_capabilities"] = list(self.tools.tools)
            if phase == "synthesis":
                payload["reviewed_findings"] = reviewed_findings(state["plan_state"])
                for task in payload["investigation"]["tasks"]:
                    task.pop("result", None)
            payload["investigation"].pop("reviewed_results", None)
            payload["tools"] = ([{"name": t.name, "version": t.version, "description": t.description}
                                 for t in allowed.tools.values()] if phase == "executing" and not closing else [])
            payload["progress"].update(remaining_tokens=remaining, closing=closing)
            if closing:
                payload["progress"].update(close_reason=close_reason,
                    instruction="本轮开始收尾。提交已有发现，并说明尚未执行的补查及收尾原因。")
            if phase == "reflecting" or closing:
                excerpts = self.store.retained_body_excerpt(state)
                if excerpts:
                    payload["investigation"]["retained_body_excerpts"] = excerpts
        schema = strict_schema(self.action_model, deepseek=self.phased and self.store.snapshot["ai"]["provider"] == "deepseek")
        fixed = len(json.dumps({"system_prompt": self.system_prompt(state), "payload": payload,
            "response_schema": schema}, ensure_ascii=False).encode()) + 2048
        available = (self.settings["max_context_chars"] - len(self.system_prompt(state))
                     - len(json.dumps(payload, ensure_ascii=False)) - 100)
        window = self.settings.get("context_window_tokens")
        if self.phased:
            history_budget = remaining - fixed - self.store.snapshot["ai"]["max_tokens"]
            if phase == "executing" and not closing and not pending:
                if history_budget <= reserve and state["evidence"]:
                    if not compact_tools and self.store.remaining_evidence_tool_names(state) & self.tools.tools.keys():
                        return await self.build_payload(state, reduction, compact_tools=True)
                    return await self.build_payload(state, reduction, close_now=True)
                if history_budget > reserve:
                    history_budget -= reserve
            available = min(available, 9000, max(0, history_budget // 4))
        if window is not None:
            # 没有可靠 tokenizer 时按 UTF-8 字节保守估算，并明确不当作实际用量。
            available = min(available, (window - fixed - self.store.snapshot["ai"]["max_tokens"]) // 4)
        if available <= 0:
            if self.phased and remaining < fixed + self.store.snapshot["ai"]["max_tokens"]:
                raise AgentLimit("token_budget")
            raise AgentLimit("context_budget")
        history, summary = compact_context(await self.store.history(), available // reduction)
        await self.store.context_summary(summary)
        payload.update(messages=history, history_summary=json.loads(summary) if summary else {})
        if len(self.system_prompt(state)) + len(json.dumps(payload, ensure_ascii=False)) > self.settings["max_context_chars"]:
            raise AgentLimit("context_budget")
        return payload

    async def run(self):
        """启动本次 Agent 执行，发送生命周期事件，并记录向外抛出的异常。"""
        state = await self.check()
        try:
            await self.emit("agent_start", {"resume_count": state["resume_count"]})
            await self._run()
        except (ExecutionLost, asyncio.CancelledError):
            raise
        except Exception as exc:
            await self.emit("on_error", {"error_type": type(exc).__name__})
            raise

    async def _run(self):
        """优先恢复已完成的响应和待执行工具，再向模型请求下一步行动。"""
        while True:
            state = await self.check()
            if state["final_result"] is not None:
                await self.emit("before_finish", {"analysis": state["final_result"]},
                                turn_id=uuid5(self.store.session_id, f"turn:{state['next_turn'] - 1}"))
                await self.check()
                status = await self.final_status(state["final_result"])
                await self.finish(status, "completed" if status == "success" else
                    "unresolved_questions" if state["final_result"]["findings"] else "insufficient_evidence")
                return
            pending = await self.store.pending_tools()
            for call in pending:
                await self.execute_tool(call)
            if state["next_turn"]:
                await self.store.complete_tool_turn(uuid5(self.store.session_id, f"turn:{state['next_turn'] - 1}"))
            if pending:
                await self.emit("turn_end", {"status": "tools_completed"}, turn_id=pending[0]["turn_id"],
                                model_call_id=pending[0]["model_call_id"])
            if state["plan_state"] is not None:
                await self.store.replan_stalled()
            state = await self.check()
            if state["next_turn"] >= self.settings["max_turns"]:
                raise AgentLimit("max_turns")
            turn_id = uuid5(self.store.session_id, f"turn:{state['next_turn']}")
            await self.emit("turn_start", {"turn": state["next_turn"]}, turn_id=turn_id)
            action, call_id, tool_versions = await self.next_action(turn_id, state)
            # 检测到连续重复后仍允许模型提交总结，避免在已有证据时直接截断。
            if not self.phased and state["no_progress"] >= self.settings.get("no_progress_limit", 3) and action.tool_calls:
                raise AgentLimit("no_progress")
            if action.final is not None:
                await self.emit("before_finish", {"analysis": action.final.model_dump(mode="json")},
                                turn_id=turn_id, model_call_id=call_id)
                await self.check()
            await self.store.decision(turn_id, call_id, action, tool_versions=tool_versions)
            if action.final is not None:
                await self.emit("turn_end", {"status": "final_ready"}, turn_id=turn_id, model_call_id=call_id)
                status = await self.final_status(action.final.model_dump(mode="json"))
                await self.finish(status, "completed" if status == "success" else
                    "unresolved_questions" if action.final.findings else "insufficient_evidence")
                return

    async def next_action(self, turn_id, state):
        """复用已保存的模型响应；没有可复用结果时，按预算和重试限制调用模型。"""
        attempts = await self.store.model_attempts(turn_id)
        # 进程可能在模型响应已保存、但对应工具执行记录尚未创建时中断。
        for prior in attempts:
            if prior["status"] == "success":
                if self.phased and state["plan_state"]["phase"] == "synthesis":
                    action = decode_action(prior["response"], phase_output("synthesis", self.tools, report=self.report_output), state["plan_state"])
                elif self.phased:
                    # 重放已成功校验的决定，不按已结算后的预算重算旧请求结构。
                    saved = json.loads(prior["response"])
                    saved.pop("assessments", None)
                    action = AgentAction.model_validate_json(json.dumps(saved), strict=True)
                else:
                    action = AgentAction.model_validate_json(prior["response"], strict=True)
                await self.validate_completion(action)
                # 响应可能在创建工具记录之前已保存，恢复时沿用该请求声明的工具版本。
                versions = {tool["name"]: tool.get("version", "1")
                    for tool in prior["request"].get("payload", {}).get("tools", [])}
                return action, prior["id"], versions
        payload = await self.build_payload(state)
        ai = self.store.snapshot["ai"]
        exhausted_reason = "model_attempts_exhausted"
        for model in ai["models"] or [None]:
            while True:
                previous = [c for c in attempts if c["model"] == model and c["execution_version"] == self.store.version]
                invalid = sum(c["status"] == "invalid" for c in previous)
                failures = sum(c["status"] in ("failed", "interrupted") for c in previous)
                overflow = sum(c.get("error_type") == "ContextOverflow" for c in previous)
                completion = sum(c.get("error_type") == "CompletionIssue" for c in previous)
                invalid -= completion
                failures -= overflow
                if any((c.get("error_type") or "").startswith("Permanent:") for c in previous):
                    exhausted_reason = "model_permanent_error"
                    break
                if (invalid > self.settings["format_retries"] or failures > self.settings["model_retries"]
                        or completion > self.settings.get("completion_retries", 2)
                        or overflow > self.settings.get("overflow_retries", 1)):
                    exhausted_reason = ("format_attempts_exhausted" if invalid > self.settings["format_retries"] else
                        "completion_attempts_exhausted" if completion > self.settings.get("completion_retries", 2) else
                        "context_attempts_exhausted" if overflow > self.settings.get("overflow_retries", 1)
                        else "model_attempts_exhausted")
                    break
                await self.check()
                if previous:
                    latest = previous[-1]
                    await self.wait_retry("model", len(previous), model=model,
                        hint=latest.get("usage", {}).get("retry_hint", 0))
                if self.phased and previous:
                    # 重试已经消耗预算，重新按当前余额裁剪；原成功决定仍优先重放。
                    payload = await self.build_payload(await self.store.state(), 2 ** overflow)
                elif overflow:
                    payload = await self.build_payload(state, 2 ** overflow)
                feedback = next((c.get("usage", {}).get("validation_feedback") for c in reversed(previous)
                    if c.get("usage", {}).get("validation_feedback")), None)
                request = self.scrub({**payload, **({"validation_feedback": feedback} if feedback else {})})
                system_prompt = self.system_prompt(state)
                model_input = self.scrub({"system_prompt": system_prompt, "payload": request,
                    "response_schema": strict_schema(self.action_model, deepseek=self.phased and ai["provider"] == "deepseek")})
                await self.emit("before_model", {"model": model, "request": model_input}, turn_id=turn_id,
                                attempt=len(previous) + 1, key=f"{model}:{self.store.version}")
                await self.check()
                input_bound = len(json.dumps(model_input, ensure_ascii=False).encode()) + 2048
                reserved = input_bound + ai["max_tokens"]
                if self.settings.get("context_window_tokens") and reserved > self.settings["context_window_tokens"]:
                    raise AgentLimit("context_budget")
                prices = self.settings["input_price_per_million"], self.settings["output_price_per_million"]
                estimate = ((input_bound * prices[0] + ai["max_tokens"] * prices[1]) / 1000000
                            if all(p is not None for p in prices) else 0)
                call_id = await self.store.reserve_model(turn_id, model, model_input, reserved, estimate)
                started, reply, action, error = perf_counter(), None, None, None
                diagnostic = {}
                model_span_id = None
                try:
                    with span("agent.model"):
                        model_span_id = current_span_id(self.store.run_id)
                        async with asyncio.timeout(self.settings["model_timeout"]):
                            if hasattr(self.client, "call_once"):
                                prompt_args = ({"system_prompt": system_prompt}
                                               if self.store.snapshot.get("phase_prompts") is not None else {})
                                reply = await self.client.call_once(request, self.action_model, model, **prompt_args)
                            else:
                                if self.store.snapshot.get("phase_prompts") is not None:
                                    raise ValueError("分阶段提示词要求模型适配器实现支持 system_prompt 的 call_once")
                                # 测试客户端和其他模型适配器可以继续实现已有的结构化调用接口。
                                value = await self.client.complete(request, self.action_model)
                                reply = ModelReply(content=value.model_dump_json(), model=model)
                        if len(reply.content) > 200000:
                            raise ValueError("模型输出超过持久化上限")
                        safe_content = json.dumps(self.scrub(json.loads(reply.content)), ensure_ascii=False)
                        action = (decode_action(safe_content, self.action_model, state["plan_state"]) if self.phased else
                                  AgentAction.model_validate_json(safe_content, strict=True))
                        await self.validate_completion(action)
                    status = "success"
                except (ExecutionLost, asyncio.CancelledError):
                    raise
                except CompletionIssue as exc:
                    status, error = "invalid", "CompletionIssue"
                    diagnostic = {"validation_feedback": str(exc)}
                except ValidationError as exc:
                    status, error = "invalid", "InvalidModelOutput"
                    diagnostic = {"validation_feedback": [{"field": list(e["loc"]), "type": e["type"]}
                        for e in exc.errors(include_input=False, include_context=False)[:8]]}
                except (ValueError, KeyError, TypeError):
                    status, error = "invalid", "InvalidModelOutput"
                    diagnostic = {"validation_feedback": "输出结构或引用无效；引用必须逐字出现在已返回的来源原文中"}
                except Exception as exc:
                    policy = classify_error(exc)
                    status = "failed"
                    error = "ContextOverflow" if policy.kind == "context_overflow" else (
                        "Permanent:" if policy.kind == "permanent" else "") + type(exc).__name__
                    diagnostic = {"retry_kind": policy.kind, "retry_hint": policy.delay_hint,
                                  "http_status": policy.status_code}
                await self.check_active()
                saved_response = None
                if reply:
                    try:
                        saved_response = json.dumps(self.scrub(json.loads(reply.content)), ensure_ascii=False)
                    except (ValueError, TypeError):
                        saved_response = self.scrub(reply.content)
                duration_ms = math.ceil((perf_counter() - started) * 1000)
                if self.phased:
                    parts = {"prompt": system_prompt, "schema": model_input["response_schema"],
                             "tools": request["tools"], "investigation": request["investigation"],
                             "history": [request["messages"], request["history_summary"]]}
                    diagnostic["input_bytes"] = {k: len(json.dumps(v, ensure_ascii=False).encode()) for k,v in parts.items()}
                diagnostic = self.scrub(diagnostic)
                await self.store.model_result(call_id, response=saved_response[:200000] if saved_response else None,
                    usage={**(reply.usage if reply else {}), **diagnostic,
                           "actual_model": reply.model if reply else model}, status=status,
                    duration_ms=duration_ms, error_type=error)
                await self.emit("after_model", {"model": model, "status": status, "error_type": error,
                    "duration_ms": duration_ms, "span_id": model_span_id, "usage": reply.usage if reply else {},
                    "response": saved_response[:200000] if saved_response else None},
                    turn_id=turn_id, model_call_id=call_id, attempt=len(previous) + 1)
                if status == "success":
                    return action, call_id, {tool["name"]: tool["version"] for tool in payload["tools"]}
                if diagnostic.get("http_status") == 402:
                    raise ModelAttemptsExhausted("model_payment_required")
                if diagnostic.get("http_status") in (401, 403):
                    raise ModelAttemptsExhausted("model_access_denied")
                attempts.append({"id": call_id, "model": model, "status": status,
                    "execution_version": self.store.version, "error_type": error, "usage": diagnostic})
        raise ModelAttemptsExhausted(exhausted_reason)

    async def claim_tool(self, call, canonical, *, previous_attempt_id=None):
        """并发重复调用等待已有执行者；取消、失权及整体时限仍能中止等待。"""
        scope_provider = self.tools.tools[call["name"]].cache_scope
        scope = await scope_provider() if scope_provider else None
        while True:
            await self.check()
            try:
                return await self.store.start_tool(call, canonical, previous_attempt_id=previous_attempt_id,
                                                   cache_scope=scope)
            except ToolCallBusy:
                await asyncio.sleep(0.05)

    async def execute_tool(self, call):
        """校验参数与执行策略，顺序执行或复用工具结果，再原子保存回填消息。"""
        await self.check()
        started, error, reused, result = perf_counter(), None, False, None
        claim = None
        execution_attempt = call["attempts"] + 1
        tool_span_id = None
        try:
            args = self.tools.validate(call["name"], call["arguments"])
            if call["tool_version"] != self.tools.tools[call["name"]].version:
                raise ToolVersionMismatch("工具版本已变化")
            canonical = args.model_dump(mode="json")
            await self.emit("before_tool", {"name": call["name"], "arguments": canonical}, turn_id=call["turn_id"],
                model_call_id=call["model_call_id"], tool_call_id=call["id"], attempt=execution_attempt)
            await self.check()
            claim = await self.claim_tool(call, canonical)
            if claim.state == "completed":
                return
            result, reused = claim.result, claim.state == "cached"
            execution_attempt = claim.attempts
            if claim.state == "exhausted":
                raise TimeoutError("工具执行次数已耗尽")
            if not reused:
                while True:
                    await self.check()
                    try:
                        with span("agent.tool"):
                            tool_span_id = current_span_id(self.store.run_id)
                            async with asyncio.timeout(self.tools.tools[call["name"]].timeout_seconds or self.settings["tool_timeout"]):
                                result = await self.tools.execute(call["name"], args,
                                    context=ToolExecutionContext(idempotency_key=claim.idempotency_key, tool_call_id=call["id"]))
                        break
                    except Exception as exc:
                        policy = classify_error(exc)
                        if policy.kind != "transient" or claim.attempts >= self.settings["tool_retries"] + 1:
                            raise
                        log_event(logger, logging.WARNING, "tool_retry", run_id=self.store.run_id,
                                  tool_call_id=str(call["id"]), span_id=tool_span_id,
                                  attempt=claim.attempts, error_type=type(exc).__name__)
                        await self.wait_retry("tool", claim.attempts, hint=policy.delay_hint,
                            tool_call_id=str(call["id"]), error_type=type(exc).__name__)
                        await self.emit("before_tool", {"name": call["name"], "arguments": canonical},
                            turn_id=call["turn_id"], model_call_id=call["model_call_id"],
                            tool_call_id=call["id"], attempt=claim.attempts + 1)
                        claim = await self.claim_tool(call, canonical, previous_attempt_id=claim.attempt_id)
                        execution_attempt = claim.attempts
        except (ExecutionLost, asyncio.CancelledError, AgentLimit, ToolCallConflict):
            raise
        except ToolVersionMismatch:
            error = "ToolVersionMismatch"
            result = {"error": error, "message": "工具版本已变化，请按当前工具声明重新发起调用"}
        except HookBlocked as exc:
            error = "HookBlocked"
            result = {"error": error, "message": self.scrub(exc.issue.reason) or "工具被执行策略拒绝"}
        except ValidationError as exc:
            error = "ValidationError"
            result = {"error": error, "message": "参数未通过校验，请修正字段后重新调用",
                "validation_feedback": [{"field": list(e["loc"]), "type": e["type"]}
                    for e in exc.errors(include_input=False, include_context=False)[:8]], "retryable": False}
        except Exception as exc:
            error = type(exc).__name__
            policy = classify_error(exc)
            result = {"error": error, "message": "工具未成功完成，请修正参数、改用其他工具或说明限制",
                "retryable": policy.kind == "transient", "attempts": claim.attempts if claim else 0,
                "http_status": policy.status_code}
        tool = self.tools.tools.get(call["name"])
        result = bounded_result(self.scrub(result), self.settings["max_tool_chars"], tool.on_truncate if tool else None)
        await self.check_active()
        duration_ms = math.ceil((perf_counter() - started) * 1000)
        saved = await self.store.tool_result(call, result, reused=reused, error_type=error,
            duration_ms=duration_ms, attempt_id=claim.attempt_id if claim else None)
        if not saved:
            return
        await self.emit("after_tool", {"name": call["name"], "result": result, "error_type": error,
            "reused": reused, "duration_ms": duration_ms, "span_id": tool_span_id,
            "status": "failed" if error else "success"},
            turn_id=call["turn_id"], model_call_id=call["model_call_id"], tool_call_id=call["id"],
            attempt=execution_attempt)
