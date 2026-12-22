"""验证 DAG 调度、独立复核、重规划及持久化恢复边界。"""
import json
import unittest
from unittest.mock import patch
from uuid import uuid5

from sqlalchemy import select

from src.analysis.settings import AgentSettings

import tests.analysis.test_agent_loop as fixtures
from src.analysis.agent.loop import AgentLoop
from src.analysis.agent.models import AgentAction, AgentLimit, CompletionIssue
from src.analysis.agent.planning import PlanManager, PlanState
from src.analysis.store import AnalysisStore
from src.db.database import ExecutionLost
from src.db.tables import analysis_messages, analysis_model_calls, analysis_sessions, analysis_tool_calls
from src.analysis.service import analysis_result, execute_analysis
from src.tasks.runs import begin_run, mark_terminated, resume_run, submit_run


def spec(key, *dependencies):
    return {"id": key, "description": "核实 " + key, "depends_on": list(dependencies),
            "completion_conditions": ["取得可核实原文"]}


def proposal(*tasks):
    return AgentAction(proposal={"reason": "根据证据安排调查", "tasks": list(tasks)})


class PlanManagerTests(unittest.TestCase):
    def test_cycle_missing_dependency_and_duplicate_id_are_rejected(self):
        for tasks in ((spec("a", "b"), spec("b", "a")), (spec("a", "missing"),), (spec("a"), spec("a"))):
            with self.subTest(tasks=tasks), self.assertRaises(CompletionIssue):
                PlanManager.advance(PlanState(), proposal(*tasks), {}, {})

    def test_dependency_order_overrides_proposal_order(self):
        state = PlanManager.advance(PlanState(), proposal(spec("b", "a"), spec("a")), {}, {})
        self.assertEqual(state.active_task_id, "a")
        self.assertEqual(state.tasks[0].status, "pending")
        with self.assertRaises(CompletionIssue):
            PlanManager.advance(state, AgentAction(final={"summary": "提前结束", "limitations": ["没有证据"]}), {}, {})

    def test_model_cannot_supply_task_status(self):
        with self.assertRaises(ValueError):
            proposal({**spec("a"), "status": "completed"})

    def test_replanner_cannot_rewrite_completed_task(self):
        state = PlanManager.advance(PlanState(), proposal(spec("a"), spec("b", "a")), {}, {})
        state.tasks[0].status = "completed"
        state.active_task_id, state.phase = "b", "replanning"
        for replacement in (proposal(spec("b")), proposal({**spec("a"), "description": "篡改已完成任务"}, spec("b"))):
            with self.assertRaises(CompletionIssue):
                PlanManager.advance(state, replacement, {}, {})

    def test_blocked_dependency_is_never_scheduled(self):
        state = PlanManager.advance(PlanState(), proposal(spec("a"), spec("b", "a")), {}, {})
        state.tasks[0].status = "blocked"
        PlanManager.schedule(state)
        self.assertEqual(state.phase, "replanning")
        self.assertIsNone(state.active_task_id)
        self.assertEqual(state.tasks[1].status, "pending")

    def test_new_clue_requests_replanning_and_is_bounded(self):
        state = PlanManager.advance(PlanState(), proposal(spec("a")), {}, {})
        state = PlanManager.advance(state, AgentAction(replan_reason="发现新线索"), {}, {})
        self.assertEqual(state.phase, "replanning")
        state = PlanManager.advance(state, proposal(spec("b")), {}, {"max_replans": 1})
        self.assertEqual(state.active_task_id, "b")
        self.assertTrue(state.limitations)
        state = PlanManager.advance(state, AgentAction(replan_reason="仍然受阻"), {}, {"max_replans": 1})
        self.assertEqual(state.phase, "synthesis")
        self.assertEqual(state.tasks[0].status, "blocked")


class PlanningDatabaseTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.AgentDatabaseTests.asyncSetUp
    asyncTearDown = fixtures.AgentDatabaseTests.asyncTearDown
    snapshot = fixtures.AgentDatabaseTests.snapshot
    final = fixtures.AgentDatabaseTests.final
    read = fixtures.AgentDatabaseTests.read
    rows = fixtures.AgentDatabaseTests.rows

    def snapshot_dag(self, **limits):
        snapshot = self.snapshot(max_turns=30, token_budget=1000000, **limits)
        snapshot["analysis"]["architecture"] = "plan_execute"
        common, phases = AgentSettings(_env_file=None).read_prompts()
        snapshot["analysis"].update(prompt=common, phase_prompts=phases)
        return snapshot

    def result(self, key="a", blocked=None):
        return AgentAction(task_result={"task_id": key, "analysis": self.final().final,
                                       "blocked_reason": blocked})

    def review(self, key="a", satisfied=True):
        return AgentAction(reflection={"task_id": key, "checks": [{"condition_index": 0,
            "satisfied": satisfied, "explanation": "按原文检查条件",
            "citations": self.final().final.findings[0].citations if satisfied else []}]})

    async def execute(self, snapshot, *actions, run_id=None):
        run_id = run_id or await submit_run(self.sessions, snapshot)
        model = fixtures.ScriptedModel(*actions)
        await execute_analysis(self.sessions, run_id, snapshot, client=model)
        return run_id, model

    async def test_phase_prompts_follow_transitions_repairs_and_persisted_requests(self):
        snapshot = self.snapshot_dag(retry_initial_seconds=0, retry_max_seconds=0)
        run_id, model = await self.execute(snapshot, self.final(), proposal(spec("a")),
            self.read(), AgentAction(replan_reason="调整取证路径"), proposal(spec("a")),
            self.read(), self.result(), self.review(), self.final())
        phases = ["planning", "planning", "executing", "executing", "replanning",
                  "executing", "executing", "reflecting", "synthesis"]
        self.assertEqual([call["orchestration"]["phase"] for call in model.calls], phases)
        self.assertIn("validation_feedback", model.calls[1])
        expected = [snapshot["analysis"]["prompt"] + "\n\n" +
                    snapshot["analysis"]["phase_prompts"][phase] for phase in phases]
        self.assertEqual(model.system_prompts, expected)
        calls = await self.rows(analysis_model_calls, run_id)
        self.assertEqual(len(calls), len(model.calls))
        for call in calls:
            request = call["request"]
            phase = request["payload"]["orchestration"]["phase"]
            self.assertEqual(request["system_prompt"], snapshot["analysis"]["prompt"] +
                             "\n\n" + snapshot["analysis"]["phase_prompts"][phase])
        self.assertEqual((await self.rows(analysis_sessions))[0]["status"], "success")

    async def test_new_protocol_closes_when_different_read_arguments_deliver_same_evidence(self):
        snapshot = self.snapshot_dag(no_progress_limit=1, retry_initial_seconds=0, retry_max_seconds=0)
        snapshot["analysis"]["phase_protocol"] = "bounded_v1"

        def action_json(action):
            return action.model_dump(exclude_defaults=True, mode="json")

        first = action_json(self.read())
        again = json.loads(json.dumps(first))
        again["tool_calls"][0]["arguments"]["length"] = 2000
        review = action_json(self.review())
        review["assessments"] = [{"finding_index": 0, "supported": True, "explanation": "逐字引文支持发现"}]
        final = action_json(self.final())
        final["final"].pop("findings")
        final["final"].update(finding_indices=[0], limitations=[], visualizations=[])
        actions = [action_json(proposal(spec("a"))), first, again, action_json(self.result()), review, final]
        run_id, model = await self.execute(snapshot, *(json.dumps(action) for action in actions))
        self.assertFalse(model.calls[1]["progress"]["closing"])
        self.assertTrue(model.calls[3]["progress"]["closing"])
        self.assertEqual([call["tools"] for call in model.calls[-3:]], [[], [], []])
        state = (await self.rows(analysis_sessions))[0]
        self.assertEqual(state["status"], "success")
        model_rows = await self.rows(analysis_model_calls, run_id)
        self.assertTrue(all(row["usage"]["input_bytes"]["schema"] > 0 for row in model_rows))

    async def test_budget_stop_commits_reviewed_evidence_with_limit(self):
        snapshot = self.snapshot_dag()
        snapshot["analysis"].update(phase_protocol="bounded_v1", screening_protocol="relevance_v1",
                                    conclusion_protocol="brief_v1", presentation_protocol="evidence_views_v1")
        review = self.review().model_dump(exclude_defaults=True, mode="json")
        review["assessments"] = [{"finding_index": 0, "supported": True, "explanation": "原文确认召回"}]
        screen = {"tool_calls": [{"name": "screen_news", "arguments": {"decisions": [
            {"news_item_id": str(self.news_id), "status": "keep", "reason": "与召回直接相关"}]}}]}
        actions = [proposal(spec("a")).model_dump(exclude_defaults=True, mode="json"),
                   self.read().model_dump(exclude_defaults=True, mode="json"), screen,
                   self.result().model_dump(exclude_defaults=True, mode="json"), review]
        original = AgentLoop.next_action

        async def stop_before_synthesis(loop, turn_id, state):
            if state["plan_state"]["phase"] == "synthesis":
                raise AgentLimit("token_budget")
            return await original(loop, turn_id, state)

        with patch.object(AgentLoop, "next_action", stop_before_synthesis):
            run_id, _ = await self.execute(snapshot, *(json.dumps(action) for action in actions))
        result = await analysis_result(self.sessions, run_id)
        self.assertEqual((result.status, result.termination_reason), ("partial", "token_budget"))
        self.assertEqual(result.analysis.findings, self.final().final.findings)
        self.assertIn("模型预算上限", result.analysis.limitations[0])
        self.assertEqual([entry["news_item_id"] for entry in result.sources], [str(self.news_id)])

    async def test_full_dag_reflection_and_serial_dependency_execution(self):
        snapshot = self.snapshot_dag(no_progress_limit=1)
        run_id, model = await self.execute(snapshot, proposal(spec("b", "a"), spec("a")),
            self.read(), self.result(), self.review(), self.read(), self.result("b"), self.review("b"), self.final())
        state = (await self.rows(analysis_sessions))[0]
        self.assertEqual(state["status"], "success")
        self.assertEqual([t["status"] for t in state["plan_state"]["tasks"]], ["completed", "completed"])
        self.assertEqual([r["task_id"] for r in await self.rows(analysis_tool_calls, run_id)], ["a", "b"])
        self.assertTrue((await self.rows(analysis_tool_calls, run_id))[1]["reused"])
        self.assertEqual(model.calls[3]["orchestration"]["phase"], "reflecting")

    async def test_failed_reflection_returns_to_react_before_dependents(self):
        run_id, _ = await self.execute(self.snapshot_dag(), proposal(spec("a"), spec("b", "a")),
            self.read(), self.result(), self.review(satisfied=False), self.read(), self.result(), self.review(),
            self.read(), self.result("b"), self.review("b"), self.final())
        calls = await self.rows(analysis_tool_calls, run_id)
        self.assertEqual([c["task_id"] for c in calls], ["a", "a", "b"])
        state = (await self.rows(analysis_sessions))[0]["plan_state"]
        self.assertEqual(len(state["tasks"][0]["reviews"]), 2)

    async def test_replan_keeps_completed_task_and_replaces_remaining_work(self):
        run_id, _ = await self.execute(self.snapshot_dag(), proposal(spec("a"), spec("b", "a")),
            self.read(), self.result(), self.review(), AgentAction(replan_reason="应核实新线索 c"),
            proposal(spec("a"), spec("c", "a")), self.read(), self.result("c"), self.review("c"),
            AgentAction(final=self.final().final.model_copy(update={"limitations": ["原步骤 b 未完成"]})))
        state = (await self.rows(analysis_sessions))[0]
        self.assertEqual(state["status"], "partial")
        self.assertEqual(state["plan_state"]["revision"], 2)
        self.assertEqual([t["id"] for t in state["plan_state"]["tasks"]], ["a", "c"])
        self.assertEqual([r["task_id"] for r in await self.rows(analysis_tool_calls, run_id)], ["a", "c"])

    async def test_reflection_cannot_use_evidence_not_read_by_current_task(self):
        snapshot = self.snapshot_dag()
        _, _ = await self.execute(snapshot, proposal(spec("a"), spec("b", "a")), self.read(), self.result(),
            self.review(), self.result("b"), self.review("b"), self.review("b"))
        state = (await self.rows(analysis_sessions))[0]
        self.assertEqual(state["status"], "failed")
        self.assertEqual(state["plan_state"]["tasks"][1]["status"], "running")

    async def test_resume_after_plan_commit_does_not_replan_or_replay_decision(self):
        snapshot = self.snapshot_dag()
        original = AnalysisStore.decision

        async def interrupt(store, *args, **kwargs):
            await original(store, *args, **kwargs)
            raise RuntimeError("提交后中断")

        run_id = await submit_run(self.sessions, snapshot)
        with patch.object(AnalysisStore, "decision", interrupt), self.assertRaises(RuntimeError):
            await self.execute(snapshot, proposal(spec("a")), run_id=run_id)
        self.assertEqual(await resume_run(self.sessions, run_id), "queued")
        with patch.object(AgentSettings, "read_prompts", side_effect=AssertionError("恢复不应读文件")):
            _, model = await self.execute(snapshot, self.read(), self.result(), self.review(), self.final(), run_id=run_id)
        self.assertEqual(len(model.calls), 4)
        expected = ["executing", "executing", "reflecting", "synthesis"]
        self.assertEqual(model.system_prompts, [snapshot["analysis"]["prompt"] + "\n\n" +
            snapshot["analysis"]["phase_prompts"][phase] for phase in expected])
        state = (await self.rows(analysis_sessions))[0]
        self.assertEqual(state["status"], "success")
        self.assertEqual(state["plan_state"]["revision"], 1)
        async with self.sessions() as session:
            decisions = (await session.execute(select(analysis_messages).where(
                analysis_messages.c.session_id == state["id"], analysis_messages.c.role == "assistant"))).all()
        self.assertEqual(len(decisions), 5)

    async def test_saved_reflection_response_recovers_without_new_model_call(self):
        snapshot = self.snapshot_dag()
        original = AnalysisStore.decision

        async def interrupt(store, turn, call, action, **kwargs):
            if action.reflection:
                raise RuntimeError("响应已保存但尚未提交复核")
            return await original(store, turn, call, action, **kwargs)

        run_id = await submit_run(self.sessions, snapshot)
        with patch.object(AnalysisStore, "decision", interrupt), self.assertRaises(RuntimeError):
            await self.execute(snapshot, proposal(spec("a")), self.read(), self.result(), self.review(), run_id=run_id)
        await resume_run(self.sessions, run_id)
        _, model = await self.execute(snapshot, self.final(), run_id=run_id)
        self.assertEqual(len(model.calls), 1)
        state = (await self.rows(analysis_sessions))[0]
        self.assertEqual(state["status"], "success")
        self.assertEqual(len(state["plan_state"]["tasks"][0]["reviews"]), 1)

    async def test_old_worker_cannot_commit_plan(self):
        snapshot = self.snapshot_dag()
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        store = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
        await store.open()
        turn = uuid5(store.session_id, "turn:0")
        call = await store.reserve_model(turn, "fixture", {}, 100, 0)
        action = proposal(spec("a"))
        await store.model_result(call, response=action.model_dump_json(), usage={}, status="success", duration_ms=1)
        await mark_terminated(self.sessions, run_id, version, "failed")
        await resume_run(self.sessions, run_id)
        with self.assertRaises(ExecutionLost):
            await store.decision(turn, call, action)

    async def test_plan_replay_is_idempotent_and_pending_tools_block_phase_changes(self):
        from src.analysis.agent.models import ToolCallConflict
        snapshot = self.snapshot_dag()
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        store = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
        await store.open()

        async def save(action):
            state = await store.state()
            turn = uuid5(store.session_id, f"turn:{state['next_turn']}")
            call = await store.reserve_model(turn, "fixture", {}, 100, 0)
            await store.model_result(call, response=action.model_dump_json(), usage={}, status="success", duration_ms=1)
            return turn, call

        action = proposal(spec("a"))
        turn, call = await save(action)
        self.assertTrue(await store.decision(turn, call, action))
        self.assertFalse(await store.decision(turn, call, action))
        self.assertEqual((await store.state())["plan_state"]["revision"], 1)
        action = self.read()
        turn, call = await save(action)
        await store.decision(turn, call, action)
        action = AgentAction(replan_reason="工具未完成时尝试切换计划")
        turn, call = await save(action)
        with self.assertRaises(ToolCallConflict):
            await store.decision(turn, call, action)
        self.assertEqual((await store.state())["plan_state"]["phase"], "executing")

    async def test_no_progress_triggers_replanner_instead_of_executing_dependents(self):
        final = self.final().final.model_copy(update={"limitations": ["重复查询没有新证据"]})
        run_id, model = await self.execute(self.snapshot_dag(no_progress_limit=1, max_replans=0),
            proposal(spec("a"), spec("b", "a")), self.read(), self.read(), AgentAction(final=final))
        state = (await self.rows(analysis_sessions))[0]
        self.assertEqual(state["status"], "partial")
        self.assertEqual(model.calls[-1]["orchestration"]["phase"], "synthesis")
        self.assertEqual([r["task_id"] for r in await self.rows(analysis_tool_calls, run_id)], ["a", "a"])

    async def test_recovery_after_tool_commit_retains_current_task_evidence(self):
        snapshot = self.snapshot_dag()
        original = AnalysisStore.tool_result

        async def interrupt(store, *args, **kwargs):
            await original(store, *args, **kwargs)
            raise RuntimeError("工具已提交后中断")

        run_id = await submit_run(self.sessions, snapshot)
        with patch.object(AnalysisStore, "tool_result", interrupt), self.assertRaises(RuntimeError):
            await self.execute(snapshot, proposal(spec("a")), self.read(), run_id=run_id)
        await resume_run(self.sessions, run_id)
        await self.execute(snapshot, self.result(), self.review(), self.final(), run_id=run_id)
        state = (await self.rows(analysis_sessions))[0]
        self.assertEqual(state["status"], "success")
        self.assertEqual(len(await self.rows(analysis_tool_calls, run_id)), 1)
