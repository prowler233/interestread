"""验证阶段提示词配置、快照隔离和模型请求的系统消息。"""
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx
from pydantic import SecretStr

from config.agent_settings import AgentSettings, PhasePromptFiles
from src.ai_client import AIClient, AISettings
from src.agent.models import AgentAction


class PromptSettingsTests(unittest.TestCase):
    def test_agent_model_config_and_snapshot_do_not_depend_on_filter_files(self):
        from config.agent_settings import load_agent_settings, load_agent_snapshot
        from config.crawl_settings import CrawlSettings
        from src.ai_client import AIConnectionSettings
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True):
            root = Path(directory)
            (root / "agent.yaml").write_text("ai:\n  provider: zhipu\n  models: [unified-model]\n", encoding="utf-8")
            with patch("config.agent_settings.ROOT", root):
                settings = load_agent_settings()
            self.assertEqual(settings.ai.models, ["unified-model"])
            connection = AIConnectionSettings(_env_file=None, url="https://model.example/api",
                                               api_key=SecretStr("private-fixture"))
            with patch("config.agent_settings.load_agent_settings", return_value=settings), \
                 patch("config.agent_settings.load_ai_connection", return_value=connection), \
                 patch.object(CrawlSettings, "load", return_value=CrawlSettings(_env_file=None)), \
                 patch("src.news.filter.load_filter_settings", side_effect=AssertionError("Agent 不读取关键词规则")):
                snapshot = load_agent_snapshot("核实资讯")
            self.assertEqual(snapshot["ai"]["models"], ["unified-model"])
            self.assertEqual(snapshot["collection_tool_protocol"], "search_refresh_v2")
            self.assertNotIn("ai", snapshot["settings"])
            self.assertNotIn("private-fixture", json.dumps(snapshot))
            self.assertNotIn("interests", snapshot)
            self.assertNotIn("filter", snapshot)

    def test_all_default_stage_files_are_read_and_snapshot_does_not_follow_edits(self):
        common, phases = AgentSettings(_env_file=None).read_prompts()
        self.assertTrue(common)
        self.assertEqual(set(phases), set(PhasePromptFiles.model_fields))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "planning.txt"
            path.write_text("原始规划指令", encoding="utf-8")
            with patch.dict(os.environ, {}, clear=True):
                settings = AgentSettings(_env_file=None, phase_prompt_files={"planning": path})
                _, snapshot = settings.read_prompts()
                path.write_text("后续修改的指令", encoding="utf-8")
                self.assertEqual(snapshot["planning"], "原始规划指令")
                self.assertEqual(settings.read_prompts()[1]["planning"], "后续修改的指令")

    def test_environment_overrides_stage_path_and_empty_file_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "planning.txt"
            path.write_text("环境指定的规划", encoding="utf-8")
            with patch.dict(os.environ, {"AGENT_PHASE_PROMPT_FILES__PLANNING": str(path)}):
                settings = AgentSettings(_env_file=None, phase_prompt_files={"planning": "missing.txt"})
                self.assertEqual(settings.read_prompts()[1]["planning"], "环境指定的规划")
                path.write_text(" \n", encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "提示词不能为空"):
                    settings.read_prompts()


class PromptRequestTests(unittest.IsolatedAsyncioTestCase):
    async def test_phase_override_is_sent_without_mutating_shared_client(self):
        common, phases = AgentSettings(_env_file=None).read_prompts()
        for provider in ("zhipu", "deepseek"):
            requests = []
            result = AgentAction(final={"summary": "暂无证据", "limitations": ["未取得资料"]})

            def respond(request):
                requests.append(json.loads(request.content))
                message = ({"tool_calls": [{"function": {
                    "name": "submit_result", "arguments": result.model_dump_json()}}]}
                    if provider == "deepseek" else {"content": result.model_dump_json()})
                return httpx.Response(200, json={"choices": [{
                    "finish_reason": "tool_calls" if provider == "deepseek" else "stop", "message": message}]})

            client = AIClient(AISettings(provider=provider, models=["fixture"],
                url="https://model.example/beta/api", api_key=SecretStr("test")),
                transport=httpx.MockTransport(respond), prompt=common)
            for phase, instruction in phases.items():
                with self.subTest(provider=provider, phase=phase):
                    prompt = common + "\n\n" + instruction
                    await client.call_once({"phase": phase}, AgentAction, "fixture", system_prompt=prompt)
                    self.assertEqual(requests[-1]["messages"][0], {"role": "system", "content": prompt})
                    self.assertEqual(client.prompt, common)
            await client.call_once({}, AgentAction, "fixture")
            self.assertEqual(requests[-1]["messages"][0]["content"], common)
