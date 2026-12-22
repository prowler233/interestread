"""阶段协议、证据强度检查及持久化参数的回归测试。"""
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

from src.analysis.settings import AgentSettings
from src.analysis.agent.loop import AgentLoop
from src.analysis.agent.models import CompletionIssue
from src.analysis.agent.phases import decode_action, phase_output, supported_findings
from src.analysis.store import AnalysisStore
from src.analysis.screening import retained_body_excerpt
from src.analysis.tools.news_tools import NewsTools


class PhaseProtocolTests(unittest.TestCase):
    def test_stage_schema_and_uuid_roundtrip(self):
        registry = NewsTools(None)
        for phase, key in (("planning", "proposal"), ("reflecting", "reflection"), ("synthesis", "final")):
            fields = phase_output(phase, registry).model_fields
            self.assertIn(key, fields)
            self.assertNotIn("tool_calls", fields)
        self.assertNotIn("tool_calls", phase_output("executing", registry, closing=True).model_fields)
        identity = str(uuid4())
        args = {"name": "read_news", "arguments": {"news_item_id": identity}}
        action = decode_action(json.dumps({"tool_calls": [args]}), phase_output("executing", registry), {})
        self.assertEqual(action.tool_calls[0].arguments["news_item_id"], identity)

    def test_title_only_cannot_pass_an_unsupported_performance_claim(self):
        output = phase_output("reflecting", None)
        plan = {"active_task_id": "check", "tasks": [{"id": "check", "result": {"findings": [
            {"text": "性能提高一倍"}]}}]}
        response = {"reflection": {"task_id": "check", "checks": [{"condition_index": 0,
            "satisfied": True, "explanation": "标题提到新品发布", "citations": []}]}, "assessments": []}
        with self.assertRaises(CompletionIssue):
            decode_action(json.dumps(response), output, plan)
        response["assessments"] = [{"finding_index": 0, "supported": False,
            "explanation": "标题仅宣布发布，未提供性能数据，正文也未给出基准。"}]
        with self.assertRaises(CompletionIssue):
            decode_action(json.dumps(response), output, plan)
        response["reflection"]["checks"][0]["satisfied"] = False
        self.assertFalse(decode_action(json.dumps(response), output, plan).reflection.checks[0].satisfied)

    def test_synthesis_selects_reviewed_text_without_rewriting_the_finding(self):
        output = phase_output("synthesis", None)
        finding = {"text": "来源宣布新品", "citations": [{"news_item_id": str(uuid4()), "quote": "新品发布"}]}
        plan = {"tasks": [{"status": "completed", "result": {"findings": [finding]}},
                          {"status": "blocked", "result": {"findings": [{"text": "未经核实"}]}}]}
        response = {"final": {"summary": "来源宣布新品", "finding_indices": [0],
                              "limitations": [], "visualizations": []}}
        action = decode_action(json.dumps(response), output, plan)
        self.assertEqual(action.final.findings[0].model_dump(mode="json"), finding)
        for indices in ([0, 0], [-1], [1]):
            response["final"]["finding_indices"] = indices
            with self.assertRaises(CompletionIssue):
                decode_action(json.dumps(response), output, plan)

    def test_failed_condition_preserves_only_findings_supported_by_this_tasks_evidence(self):
        identity = str(uuid4())
        announcement = {"text": "宣布新品", "citations": [{"news_item_id": identity, "quote": "新品发布"}]}
        performance = {"text": "性能翻倍", "citations": announcement["citations"]}
        plan = {"active_task_id": "check", "evidence_ids": [identity], "tasks": [
            {"id": "check", "result": {"findings": [announcement, performance]}}]}
        response = {"reflection": {"task_id": "check", "checks": [{"condition_index": 0,
            "satisfied": False, "explanation": "缺少性能资料"}]},
            "assessments": [{"finding_index": 1, "supported": False, "explanation": "无性能数据"},
                            {"finding_index": 0, "supported": True, "explanation": "标题宣布新品发布"}]}
        self.assertEqual(supported_findings(json.dumps(response), plan), [announcement])

    def test_closing_excerpt_comes_only_from_delivered_kept_body(self):
        body = "前文。" * 250 + "这是实际已交付的原文。"
        state = {"plan_state": {"evidence_ids": ["kept", "skipped"]}, "evidence": {
            "kept": {"screening": {"status": "keep"}, "screening_input": {"title": "标题", "content": body},
                     "snapshot": {"content": "未交付的内部全文"}},
            "skipped": {"screening": {"status": "skip"}, "screening_input": {"content": "排除项正文"}},
        }}
        excerpts = retained_body_excerpt(state)
        self.assertEqual([item["news_item_id"] for item in excerpts], ["kept"])
        self.assertIn(excerpts[0]["content"], body)
        self.assertLessEqual(len(excerpts[0]["content"]), 650)


class PhaseBudgetTests(unittest.IsolatedAsyncioTestCase):
    async def test_tight_budget_keeps_body_reads_available_before_closing(self):
        limits = AgentSettings(_env_file=None, runtime={"token_budget": 64000}).effective_limits()
        plan = {"phase": "executing", "evidence_ids": ["kept"], "tasks": []}
        state = {"plan_state": plan, "usage": {"budget_tokens": limits["token_budget"] - 34000},
                 "next_turn": 3, "no_progress": 0, "evidence": {"kept": {"screening": {"status": "keep"}}}}
        store = SimpleNamespace(limits=limits, snapshot={"phase_protocol": "bounded_v1", "question": "核实正文",
            "prompt": "根据已取得的证据分析", "ai": {"provider": "deepseek", "max_tokens": 4096}},
            investigation_progress=AsyncMock(return_value={**plan, "screening": {"pending": 0}}),
            history=AsyncMock(return_value=[]), context_summary=AsyncMock(),
            remaining_evidence_tool_names=AnalysisStore.remaining_evidence_tool_names,
            retained_body_excerpt=lambda state: [])
        registry = NewsTools(None)
        registry.tools["search_news"].description = "用于检索已保存证据。" * 1200
        loop = AgentLoop(store, None, registry, AsyncMock())
        payload = await loop.build_payload(state)
        self.assertFalse(payload["progress"]["closing"])
        self.assertEqual([tool["name"] for tool in payload["tools"]], ["read_news"])
