"""自主选择工具与直接交付结果的局部验证。"""
from copy import deepcopy
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from src.analysis.agent.models import AgentAction, CompletionIssue, ToolCall
from src.analysis.store import AnalysisStore
from src.contracts.schemas import RunCreate
from src.analysis.service import build_analysis_tools
from src.workflow.pipeline import prepare_run
from src.analysis.scope import EXTERNAL_TOOLS, apply_scope


def snapshot():
    return {"prompt": "共同提示", "phase_common": "共同提示", "phase_prompts": {"executing": "取证", "synthesis": "报告"},
            "limits": {"max_collection_calls": 3}, "collection": None, "ai": {"provider": "codex"}}


class ScopeSnapshotTests(TestCase):
    def test_scopes_share_protocol_and_library_exposes_no_external_tools(self):
        with patch("src.analysis.settings.load_agent_snapshot", side_effect=lambda q: {**deepcopy(snapshot()), "question": q}):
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
