"""验证通用工具协议、参数隔离和有来源的调查记忆。"""
import json
import unittest
from uuid import uuid4

from pydantic import ValidationError

from src.agent.context import compact_context, summarize_history
from src.agent.models import AgentAction
from src.ai_client import strict_schema
from src.service.analysis_service import build_analysis_tools
from src.tools.news_tools import SearchArgs


class AgentToolsTests(unittest.TestCase):
    def test_generated_schema_contains_only_each_tools_own_parameters(self):
        tools = build_analysis_tools(None)
        self.assertEqual(set(tools.tools), {"search_news", "read_news", "news_history", "paper_info",
            "list_sources", "search_events", "read_event"})
        for deepseek in (False, True):
            schema = strict_schema(tools.action_model(), deepseek=deepseek)
            calls = schema["properties"]["tool_calls"]["items"]["anyOf"]
            entries = {call["properties"]["name"]["enum"][0]: call["properties"]["arguments"] for call in calls}
            self.assertEqual(set(entries["read_event"]["properties"]), {"event_id", "limit", "offset"})
            self.assertNotIn("event_id", entries["search_news"]["properties"])
            self.assertTrue(all(entry["additionalProperties"] is False for entry in entries.values()))
        output = tools.action_model()
        valid = AgentAction(tool_calls=[{"name": "read_event", "arguments": {"event_id": str(uuid4())}}])
        self.assertEqual(output.model_validate_json(valid.model_dump_json()).tool_calls[0].name, "read_event")
        invalid = AgentAction(tool_calls=[{"name": "read_event", "arguments": {"query": "wrong"}}])
        with self.assertRaises(ValidationError):
            output.model_validate_json(invalid.model_dump_json())

    def test_search_rejects_reversed_and_timezone_naive_ranges(self):
        for fields in ({"published_after": "2026-11-29T00:00:00"},
                {"published_after": "2026-11-29T00:00:00Z", "published_before": "2026-11-28T00:00:00Z"}):
            with self.assertRaises(ValidationError):
                SearchArgs(query="Nova", **fields)

    def test_compacted_memory_retains_literal_evidence_queries_and_open_questions(self):
        source_id = str(uuid4())
        history = [{"role": "assistant", "content": {"message": "猜测但不能当证据",
            "open_questions": ["是否有官方回应？"], "tool_calls": [
                {"name": "search_news", "arguments": {"query": "Nova"}},
                {"name": "search_news", "arguments": {"query": "recall"}}]}},
            {"role": "tool", "content": {"name": "search_news", "result": {"items": [{
                "news_item_id": source_id, "url": "https://source.example/article", "title": "Nova recall",
                "content": "The company recalled model X."}]}}},
            {"role": "tool", "content": {"name": "search_news", "result": {"items": []}}}]
        memory = json.loads(summarize_history(history, 4000))
        self.assertEqual([call["arguments"]["query"] for call in memory["checked_tools"]], ["Nova", "recall"])
        self.assertEqual(memory["open_questions"], ["是否有官方回应？"])
        self.assertEqual(memory["source_excerpts"][-1]["quote"], "The company recalled model X.")
        self.assertEqual(memory["source_excerpts"][-1]["news_item_id"], source_id)
        self.assertNotIn("猜测", json.dumps(memory, ensure_ascii=False))
        history.append({"role": "tool", "content": {"name": "read_news", "result": {"content": "x" * 20000}}})
        recent, summary = compact_context(history, 6000)
        self.assertLessEqual(len(json.dumps(recent, ensure_ascii=False)) + len(summary), 6000)
        self.assertTrue(json.loads(summary)["source_excerpts"])
        self.assertEqual(len(history), 4)

    def test_duplicate_tool_registration_is_rejected(self):
        from src.agent.tools import ToolRegistry
        tools = build_analysis_tools(None)
        with self.assertRaises(ValueError):
            ToolRegistry([tools.tools["read_news"], tools.tools["read_news"]])
