"""自主选择工具、直接交付结果及停用持续追踪的局部验证。"""
from copy import deepcopy
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from src.agent.models import AgentAction, CompletionIssue, ToolCall
from src.db.analysis_store import AnalysisStore
from src.schemas import RunCreate
from src.service.analysis_service import build_analysis_tools
from src.service.workflow.pipeline import prepare_run
from src.service.investigation_policy import EXTERNAL_TOOLS, apply_scope
from src.service.event_service import event_analysis_snapshot, update_event


def snapshot():
    return {"prompt": "共同提示", "phase_common": "共同提示", "phase_prompts": {"executing": "取证", "synthesis": "报告"},
            "limits": {"max_collection_calls": 3}, "collection": None, "ai": {"provider": "codex"}}


class ScopeSnapshotTests(TestCase):
    def test_scopes_share_protocol_and_library_exposes_no_external_tools(self):
        with patch("config.agent_settings.load_agent_snapshot", side_effect=lambda q: {**deepcopy(snapshot()), "question": q}):
            library = prepare_run(RunCreate(task_type="agent", question="核实电池召回", investigation_scope="library"))
            comprehensive = prepare_run(RunCreate(task_type="agent", question="核实电池召回"))
        self.assertEqual(library["execution"]["resolved_mode"], "agent")
        self.assertEqual(comprehensive["analysis"]["investigation_scope"], "comprehensive")
        store = AnalysisStore(object(), uuid4(), 1, library["analysis"])
        tools = build_analysis_tools(object(), store).tools
        self.assertIn("search_news", tools)
        self.assertIn("read_news", tools)
        self.assertNotIn("read_event", tools)
        self.assertEqual(comprehensive["analysis"]["tool_result_protocol"], "direct_v1")
        self.assertFalse(comprehensive["analysis"].get("semantic_v1"))
        self.assertTrue(EXTERNAL_TOOLS.isdisjoint(tools))
        self.assertEqual(set(library["analysis"]["phase_prompts"]), set(comprehensive["analysis"]["phase_prompts"]))
        with self.assertRaises(ValueError):
            RunCreate(task_type="workflow", investigation_scope="library")

    def test_event_snapshot_is_an_existing_agent_task(self):
        event = {"id": uuid4(), "owner_id": None, "title": "电池召回", "seed_news_id": uuid4(),
                 "identity": None, "settings": {"mode": "ai", "deadline_seconds": 900}}
        with patch("config.agent_settings.load_agent_snapshot", side_effect=lambda q: {**deepcopy(snapshot()), "question": q}):
            value = event_analysis_snapshot(event)
        self.assertEqual(value["event_id"], str(event["id"]))
        self.assertEqual(value["execution"]["resolved_mode"], "agent")
        self.assertEqual(value["analysis"]["investigation_scope"], "library")
        self.assertIn(str(event["seed_news_id"]), value["analysis"]["question"])


class ScopeExecutionTests(IsolatedAsyncioTestCase):
    async def test_external_can_run_without_prior_library_search(self):
        store = AnalysisStore(object(), uuid4(), 1, apply_scope(snapshot(), "comprehensive"))
        session = SimpleNamespace(execute=AsyncMock(side_effect=AssertionError("不应强制查询资讯库")))
        action = AgentAction(tool_calls=[ToolCall(name="web_search", arguments={"query": "电池召回"})])
        await store.validate_action(action, session=session)
        session.execute.assert_not_awaited()
        store.snapshot["investigation_scope"] = "library"
        with self.assertRaises(CompletionIssue):
            await store.validate_action(action, session=session)

    async def test_tracking_mutations_are_disabled(self):
        from fastapi import HTTPException
        from src.api.news import create_event, refresh_event
        for operation in (lambda: create_event(None), lambda: refresh_event(None, uuid4())):
            with self.assertRaises(HTTPException) as raised:
                await operation()
            self.assertEqual(raised.exception.status_code, 410)

    async def test_event_ai_delegates_to_shared_executor(self):
        value = {"analysis": {"question": "召回事件"}, "execution": {"resolved_mode": "agent"}}
        sessions, run_id, client = object(), uuid4(), object()
        with patch("src.service.analysis_service.execute_analysis", new_callable=AsyncMock) as execute:
            await update_event(sessions, run_id, value, client)
        execute.assert_awaited_once_with(sessions, run_id, value, client=client)
