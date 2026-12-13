"""Agent 持久化验收测试：使用隔离的 PostgreSQL 和真实业务服务，不调用外部模型。"""
import asyncio
import json
import unittest
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch
from uuid import UUID, uuid4, uuid5

import httpx
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from pydantic import Field, SecretStr
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from config.agent_settings import AgentSettings
from config.api_settings import APISettings
from config.connect_settings import DatabaseSettings
from src.ai_client import AIClient, AISettings, ModelReply, strict_schema
from src.agent.loop import AgentLoop
from src.agent.context import compact_context
from src.agent.hooks import HookDecision, HookRegistry
from src.agent.models import AgentAction, StrictModel, ToolCallConflict
from src.agent.tools import Tool, ToolRegistry
from src.db.analysis_store import AnalysisStore, purge_expired_traces
from src.tools.news_tools import NewsTools
from src.db.database import ExecutionLost, now
from src.db.tables import (
    analysis_messages,
    analysis_model_calls,
    analysis_sessions,
    analysis_tool_calls,
    metadata,
    processing_runs,
    news_items,
)
from src.db.save_run_results import save_collected_news
from src.main import create_app
from src.news.enrich import item_identity
from src.news.filter import FilterOutcome
from src.news.parse import NewsItem
from src.service.analysis_service import analysis_result, build_analysis_tools, execute_analysis
from src.service.run_service import (begin_run, cancel_run, heartbeat, mark_terminated,
                                    require_run, resume_run, submit_run)
from src.worker import execute_run


def action(*calls):
    return AgentAction(tool_calls=[{"name": name, "arguments": args} for name, args in calls])


class ScriptedModel:
    def __init__(self, *responses, usage=True):
        self.responses = list(responses)
        self.calls = []
        self.system_prompts = []
        self.usage = usage

    async def call_once(self, payload, output, model=None, *, system_prompt=None):
        self.calls.append(payload)
        self.system_prompts.append(system_prompt)
        if not self.responses:
            raise AssertionError("Unexpected model call")
        response = self.responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        raw = response if isinstance(response, str) else response.model_dump_json()
        return ModelReply(content=raw, usage={"prompt_tokens": 100, "completion_tokens": 50} if self.usage else {}, model=model)


class AgentUnitTests(unittest.IsolatedAsyncioTestCase):
    async def test_provider_single_call_preserves_usage_and_existing_complete(self):
        final = AgentAction(final={"summary": "No data", "findings": [], "limitations": ["No evidence"]})
        transport = httpx.MockTransport(lambda request: httpx.Response(200, json={
            "model": "fixture", "usage": {"prompt_tokens": 40, "completion_tokens": 20},
            "choices": [{"finish_reason": "stop", "message": {"content": final.model_dump_json()}}]}))
        client = AIClient(AISettings(provider="zhipu", models=["fixture"], url="https://model.example/api",
                                    api_key=SecretStr("fixture-secret")), transport=transport, prompt="test")
        output = build_analysis_tools(None).action_model()
        reply = await client.call_once({}, output, "fixture")
        self.assertEqual(reply.usage["prompt_tokens"], 40)
        self.assertEqual((await client.complete({}, output)).final.summary, "No data")
        schema = strict_schema(output)
        calls = schema["properties"]["tool_calls"]["items"]["anyOf"]
        search = next(call for call in calls if call["properties"]["name"]["enum"] == ["search_news"])
        args = search["properties"]["arguments"]
        self.assertIn("query", args["properties"])
        self.assertFalse(args["additionalProperties"])

    def test_context_is_bounded_without_mutating_journal(self):
        history = [{"role": "assistant", "content": {"message": "x" * 6000}} for _ in range(20)]
        recent, summary = compact_context(history, 12000)
        self.assertEqual(len(history), 20)
        self.assertLessEqual(len(json.dumps(recent, ensure_ascii=False)) + len(summary), 12000)

    async def test_provider_invalid_reply_type_uses_bounded_format_repair(self):
        final = AgentAction(final={"summary": "No data", "findings": [], "limitations": ["No evidence"]})
        requests = []
        def respond(request):
            requests.append(json.loads(request.content))
            return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {
                "content": {"invalid": "object"} if len(requests) == 1 else final.model_dump_json()}}]})
        client = AIClient(AISettings(provider="zhipu", models=["fixture"], url="https://model.example/api",
            api_key=SecretStr("fixture-secret"), format_retries=1), transport=httpx.MockTransport(respond), prompt="test")
        self.assertEqual((await client.complete({}, AgentAction)).final.summary, "No data")
        self.assertEqual(len(requests), 2)
        self.assertIn("validation_errors", json.loads(requests[1]["messages"][1]["content"]))


class AgentPostgresTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.schema = "test_agent_" + uuid4().hex
        url = DatabaseSettings().sqlalchemy_url()
        self.admin = create_async_engine(url)
        async with self.admin.begin() as connection:
            await connection.execute(text(f'CREATE SCHEMA "{self.schema}"'))
        self.engine = create_async_engine(url, connect_args={"options": f"-csearch_path={self.schema}"})
        self.sessions = async_sessionmaker(self.engine)
        async with self.engine.begin() as connection:
            await connection.run_sync(metadata.create_all)
        seed_run = await submit_run(self.sessions, {"fixture": "seed"})
        version, _ = await begin_run(self.sessions, seed_run, {})
        self.news = NewsItem(channel="feed", source="arxiv", title="Nova battery recall",
            url="https://arxiv.org/abs/2601.12345", content="Nova recalled model X due to fire risk.",
            author="Fixture author", observed_at=now())
        self.news_id = item_identity(self.news)
        async with self.sessions.begin() as session:
            await save_collected_news(session, seed_run, now(), [self.news], [self.news],
                                      [FilterOutcome(index=0, status="kept", reason="fixture")])
        await mark_terminated(self.sessions, seed_run, version, "success")

    async def asyncTearDown(self):
        await self.engine.dispose()
        async with self.admin.begin() as connection:
            await connection.execute(text(f'DROP SCHEMA "{self.schema}" CASCADE'))
        await self.admin.dispose()

    def snapshot(self, **limits):
        from config.agent_settings import ContextSettings
        settings = AgentSettings(_env_file=None,
            context={key: value for key, value in limits.items() if key in ContextSettings.model_fields},
            runtime={key: value for key, value in limits.items() if key not in ContextSettings.model_fields}).effective_limits()
        ai = AISettings(provider="zhipu", models=["fixture"], max_tokens=512).model_dump(
            mode="json", exclude={"url", "api_key"})
        return {"execution": {"task_type": "agent", "resolved_mode": "agent", "mode_reason": "fixture"},
                "analysis": {"question": "What happened to Nova?", "limits": settings, "ai": ai, "prompt": "test"}}

    def final(self, quote="Nova recalled model X due to fire risk."):
        return AgentAction(final={"summary": "Nova recalled model X.", "findings": [{
            "text": "The stored article reports a recall.",
            "citations": [{"news_item_id": str(self.news_id), "quote": quote}]}], "limitations": []})

    def read(self):
        return action(("read_news", {"news_item_id": str(self.news_id)}))

    def http(self, authenticated=False):
        settings = APISettings(auth_enabled=authenticated, key=SecretStr("test-key"))
        app = create_app(session_factory=self.sessions, api_settings=settings)
        app.state.sessions, app.state.api_settings = self.sessions, settings
        return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")

    async def rows(self, table, run_id=None):
        async with self.sessions() as session:
            query = select(table)
            if run_id is not None:
                ids = select(analysis_sessions.c.id).where(analysis_sessions.c.run_id == run_id)
                query = query.where(table.c.session_id.in_(ids))
            return [dict(r) for r in (await session.execute(query)).mappings()]

    async def prepare_tool_turn(self, decision, *, tools=None, **limits):
        """创建未结束的分析会话，便于直接验证工具的领取与提交边界。"""
        snapshot = self.snapshot(**limits)
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        store = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
        await store.open()
        registry = tools if tools is not None else NewsTools(self.sessions)
        await self.save_tool_decision(store, decision, registry)
        loop = AgentLoop(store, ScriptedModel(), registry, lambda: heartbeat(self.sessions, run_id, version))
        return store, loop, await store.pending_tools()

    async def save_tool_decision(self, store, decision, registry):
        state = await store.state()
        turn_id = uuid5(store.session_id, f"turn:{state['next_turn']}")
        call_id = await store.reserve_model(turn_id, "fixture", {}, 100, 0)
        await store.model_result(call_id, response=decision.model_dump_json(), usage={}, status="success", duration_ms=1)
        await store.decision(turn_id, call_id, decision,
            tool_versions={name: tool.version for name, tool in registry.tools.items()})
        return turn_id, call_id

    async def test_tool_decision_replay_is_idempotent_and_conflicts_are_rejected(self):
        store, loop, calls = await self.prepare_tool_turn(self.read())
        count = len(await self.rows(analysis_messages, store.run_id))
        self.assertFalse(await store.decision(calls[0]["turn_id"], calls[0]["model_call_id"], self.read()))
        self.assertEqual((await store.state())["next_turn"], 1)
        self.assertEqual(len(await self.rows(analysis_messages, store.run_id)), count)
        with self.assertRaises(ToolCallConflict):
            await store.decision(calls[0]["turn_id"], calls[0]["model_call_id"],
                action(("read_news", {"news_item_id": str(self.news_id), "length": 10})))

    async def test_normalized_parameters_reuse_results_with_session_and_version_isolation(self):
        tools, executions = NewsTools(self.sessions), []
        original = tools.tools["read_news"].execute
        async def counted(args):
            executions.append(args.model_dump(mode="json"))
            return await original(args)
        tools.tools["read_news"].execute = counted
        decision = action(("read_news", {"news_item_id": str(self.news_id)}),
            ("read_news", {"length": 3000, "offset": 0, "news_item_id": str(self.news_id)}),
            ("read_news", {"news_item_id": str(self.news_id), "length": 10}))
        store, loop, calls = await self.prepare_tool_turn(decision, tools=tools)
        for call in calls:
            await loop.execute_tool(call)
        rows = sorted(await self.rows(analysis_tool_calls, store.run_id), key=lambda row: row["position"])
        self.assertEqual(len(executions), 2)
        self.assertEqual(rows[0]["idempotency_key"], rows[1]["idempotency_key"])
        self.assertNotEqual(rows[0]["idempotency_key"], rows[2]["idempotency_key"])
        self.assertEqual([row["attempts"] for row in rows], [1, 0, 1])
        self.assertEqual(rows[1]["reused"], 1)
        other, other_loop, other_calls = await self.prepare_tool_turn(self.read(), tools=tools)
        await other_loop.execute_tool(other_calls[0])
        self.assertEqual(len(executions), 3)
        tools.tools["read_news"].version = "2"
        await self.save_tool_decision(store, self.read(), tools)
        await loop.execute_tool((await store.pending_tools())[0])
        self.assertEqual(len(executions), 4)
        versioned = next(row for row in await self.rows(analysis_tool_calls, store.run_id) if row["tool_version"] == "2")
        self.assertNotEqual(rows[0]["idempotency_key"], versioned["idempotency_key"])

    async def test_concurrent_same_call_and_same_parameters_execute_only_once(self):
        tools, executions = NewsTools(self.sessions), []
        entered, all_requested, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        original = tools.tools["read_news"].execute
        async def slow(args):
            executions.append(True)
            entered.set()
            await release.wait()
            return await original(args)
        tools.tools["read_news"].execute = slow
        store, loop, calls = await self.prepare_tool_turn(action(
            ("read_news", {"news_item_id": str(self.news_id)}),
            ("read_news", {"news_item_id": str(self.news_id)})), tools=tools)
        requests, completions = [], []
        @loop.hooks.on("before_tool")
        async def requested(event):
            requests.append(event)
            if len(requests) == 3:
                all_requested.set()
        @loop.hooks.on("after_tool")
        async def completed(event):
            completions.append(event)
        pending = [asyncio.create_task(loop.execute_tool(call)) for call in (calls[0], calls[0], calls[1])]
        try:
            await asyncio.wait_for(asyncio.gather(entered.wait(), all_requested.wait()), timeout=10)
            self.assertEqual(sum(row["status"] == "running" for row in await self.rows(
                analysis_tool_calls, store.run_id)), 1)
        finally:
            release.set()
        await asyncio.wait_for(asyncio.gather(*pending), timeout=10)
        rows = await self.rows(analysis_tool_calls, store.run_id)
        self.assertEqual(len(executions), 1)
        self.assertEqual(sum(row["reused"] for row in rows), 1)
        self.assertEqual(sum(row["attempts"] for row in rows), 1)
        self.assertEqual(len(completions), 2)
        self.assertEqual(sum(row["role"] == "tool" for row in await self.rows(analysis_messages, store.run_id)), 2)

    async def test_tool_result_replay_is_idempotent_and_cannot_overwrite_saved_result(self):
        store, loop, calls = await self.prepare_tool_turn(self.read())
        call = calls[0]
        canonical = loop.tools.validate(call["name"], call["arguments"]).model_dump(mode="json")
        claim = await store.start_tool(call, canonical)
        result = {"content": "已保存的工具结果"}
        with self.assertRaises(ExecutionLost):
            await store.tool_result(call, result, duration_ms=1, attempt_id=uuid4())
        self.assertTrue(await store.tool_result(call, result, duration_ms=1, attempt_id=claim.attempt_id))
        count = len(await self.rows(analysis_messages, store.run_id))
        self.assertFalse(await store.tool_result(call, result, duration_ms=2, attempt_id=claim.attempt_id))
        self.assertEqual(len(await self.rows(analysis_messages, store.run_id)), count)
        with self.assertRaises(ToolCallConflict):
            await store.tool_result(call, {"content": "改写结果"}, duration_ms=1, attempt_id=claim.attempt_id)
        changed = {**call, "arguments": {"news_item_id": str(self.news_id), "length": 10}}
        with self.assertRaises(ToolCallConflict):
            await store.start_tool(changed, canonical)

    async def test_retry_rotates_token_and_old_attempt_cannot_commit(self):
        store, loop, calls = await self.prepare_tool_turn(self.read())
        call = calls[0]
        canonical = loop.tools.validate(call["name"], call["arguments"]).model_dump(mode="json")
        first = await store.start_tool(call, canonical)
        second = await store.start_tool(call, canonical, previous_attempt_id=first.attempt_id)
        self.assertNotEqual(first.attempt_id, second.attempt_id)
        self.assertEqual(second.attempts, 2)
        with self.assertRaises(ExecutionLost):
            await store.tool_result(call, {"content": "旧尝试"}, duration_ms=1, attempt_id=first.attempt_id)
        self.assertTrue(await store.tool_result(call, {"content": "新尝试"}, duration_ms=1,
                                               attempt_id=second.attempt_id))
        with self.assertRaises(ExecutionLost):
            await store.tool_result(call, {"content": "新尝试"}, duration_ms=1, attempt_id=first.attempt_id)

    async def test_recovered_model_response_keeps_its_original_tool_version(self):
        snapshot = self.snapshot()
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        store = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
        await store.open()
        tools = NewsTools(self.sessions)
        turn_id = uuid5(store.session_id, "turn:0")
        call_id = await store.reserve_model(turn_id, "fixture", {"payload": {"tools": tools.declarations()}}, 100, 0)
        await store.model_result(call_id, response=self.read().model_dump_json(), usage={}, status="success", duration_ms=1)
        await mark_terminated(self.sessions, run_id, version, "failed")
        await resume_run(self.sessions, run_id)
        tools.tools["read_news"].version = "2"
        model = ScriptedModel(self.read(), self.final())
        await execute_analysis(self.sessions, run_id, snapshot, client=model, tools=tools)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        records = sorted(await self.rows(analysis_tool_calls, run_id), key=lambda row: row["tool_version"])
        self.assertEqual([row["tool_version"] for row in records], ["1", "2"])
        self.assertEqual(records[0]["error_type"], "ToolVersionMismatch")
        self.assertEqual(records[0]["attempts"], 0)
        self.assertEqual(records[1]["status"], "success")

    async def test_recovery_reclaims_tool_and_exhausted_attempts_do_not_execute_again(self):
        for retries in (0, 1):
            with self.subTest(retries=retries):
                store, loop, calls = await self.prepare_tool_turn(self.read(), tool_retries=retries)
                call = calls[0]
                canonical = loop.tools.validate(call["name"], call["arguments"]).model_dump(mode="json")
                first = await store.start_tool(call, canonical)
                async with self.sessions.begin() as session:
                    await session.execute(update(processing_runs).where(processing_runs.c.id == store.run_id).values(
                        lease_expires_at=now() - timedelta(seconds=1)))
                version, _ = await begin_run(self.sessions, store.run_id, {})
                fresh = AnalysisStore(self.sessions, store.run_id, version, store.snapshot)
                await fresh.open()
                current_loop = AgentLoop(fresh, ScriptedModel(), loop.tools,
                    lambda: heartbeat(self.sessions, store.run_id, version))
                await current_loop.execute_tool((await fresh.pending_tools())[0])
                row = (await self.rows(analysis_tool_calls, store.run_id))[0]
                self.assertEqual(row["status"], "success" if retries else "failed")
                self.assertEqual(row["attempts"], 2 if retries else 1)
                with self.assertRaises(ExecutionLost):
                    await store.tool_result(call, {}, duration_ms=1, attempt_id=first.attempt_id)

    async def test_pending_tool_version_change_is_rejected_and_failures_are_not_cached(self):
        tools, attempts = NewsTools(self.sessions), []
        original = tools.tools["read_news"].execute
        async def flaky(args):
            attempts.append(True)
            if len(attempts) == 1:
                raise OSError("模拟短暂失败")
            return await original(args)
        tools.tools["read_news"].execute = flaky
        store, loop, calls = await self.prepare_tool_turn(self.read(), tools=tools, tool_retries=0)
        tools.tools["read_news"].version = "2"
        await loop.execute_tool(calls[0])
        self.assertEqual(attempts, [])
        self.assertEqual((await self.rows(analysis_tool_calls, store.run_id))[0]["error_type"], "ToolVersionMismatch")
        for _ in range(2):
            await self.save_tool_decision(store, self.read(), tools)
            await loop.execute_tool((await store.pending_tools())[0])
        self.assertEqual(len(attempts), 2)
        self.assertEqual(sum(row["reused"] for row in await self.rows(analysis_tool_calls, store.run_id)), 0)

    async def test_default_agent_api_four_tools_trace_and_idempotency(self):
        snapshot = self.snapshot()
        # 本测试注入脚本模型，系统范围用无需 API Key 的本地模式，不借用用户凭据。
        snapshot["analysis"]["ai"]["provider"] = "codex"
        async with self.http() as client, self.assert_snapshot_loader(snapshot):
            response = await client.post("/api/runs", json={"question": "What happened to Nova?"})
            self.assertEqual(response.status_code, 202, response.text)
            run = response.json()
            self.assertEqual((run["task_type"], run["resolved_mode"]), ("agent", "agent"))
            self.assertEqual((await client.get(run["result_url"])).status_code, 409)
            model = ScriptedModel(action(("search_news", {"query": "Nova"}),
                ("read_news", {"news_item_id": str(self.news_id)}),
                ("news_history", {"news_item_id": str(self.news_id)}),
                ("paper_info", {"news_item_id": str(self.news_id)})), self.final())
            run_id = UUID(run["run_id"])
            await execute_run(run_id, session_factory=self.sessions, ai_client=model)
            result = await client.get(run["result_url"])
            self.assertEqual(result.status_code, 200, result.text)
            self.assertEqual(result.json()["status"], "success", result.text)
            self.assertEqual(result.json()["sources"][0]["url"], str(self.news.url))
            self.assertEqual(result.json()["usage"]["input_tokens"], 200)
            self.assertIsNone(result.json()["usage"]["cost_usd"])
            trace = (await client.get(f"/api/runs/{run_id}/analysis/trace?kind=tool_calls")).json()
            self.assertEqual(trace["total"], 4)
            self.assertTrue(all(r["status"] == "success" for r in trace["items"]))
            self.assertEqual({r["position"] for r in trace["items"]}, {0, 1, 2, 3})
            calls = (await client.get(f"/api/runs/{run_id}/analysis/trace?kind=model_calls")).json()
            self.assertIn("system_prompt", calls["items"][0]["request"])
            self.assertIn("response_schema", calls["items"][0]["request"])
            await execute_run(run_id, session_factory=self.sessions, ai_client=model)
            self.assertEqual(len(model.calls), 2)

    def assert_snapshot_loader(self, snapshot):
        # 把同步补丁包装成异步上下文管理器，方便与异步 HTTP 客户端一起使用。
        class Loader:
            async def __aenter__(self):
                self.patch = patch("config.agent_settings.load_agent_snapshot", return_value=snapshot["analysis"])
                self.patch.start()
                from config.llm_settings import LLMSettings, ProviderSettings
                catalog = LLMSettings(providers={"zhipu": ProviderSettings(
                    endpoint="https://model.example/api", models=["fixture"], output_mode="json_schema")})
                self.catalog_patch = patch("src.service.llm_service.load_llm_settings", return_value=catalog)
                self.catalog_patch.start()
            async def __aexit__(self, *args):
                self.catalog_patch.stop()
                self.patch.stop()
        return Loader()

    async def test_recover_saved_response_without_another_model_call(self):
        snapshot = self.snapshot()
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        store = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
        await store.open()
        turn_id = uuid5(store.session_id, "turn:0")
        call_id = await store.reserve_model(turn_id, "fixture", {}, 100, 0)
        await store.model_result(call_id, response=self.read().model_dump_json(),
            usage={"prompt_tokens": 50, "completion_tokens": 20}, status="success", duration_ms=1)
        await mark_terminated(self.sessions, run_id, version, "failed")
        self.assertEqual(await resume_run(self.sessions, run_id), "queued")
        model = ScriptedModel(self.final())
        await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        self.assertEqual(len(model.calls), 1)
        self.assertEqual(len(await self.rows(analysis_tool_calls, run_id)), 1)
        self.assertEqual((await self.rows(analysis_sessions))[0]["resume_count"], 1)

    async def test_recover_after_tool_commit_reuses_completed_tools(self):
        snapshot = self.snapshot()
        run_id = await submit_run(self.sessions, snapshot)
        model = ScriptedModel(action(("read_news", {"news_item_id": str(self.news_id)}),
                                     ("news_history", {"news_item_id": str(self.news_id)})), self.final())
        original = AnalysisStore.tool_result
        async def interrupted(store, call, result, **kwargs):
            await original(store, call, result, **kwargs)
            raise asyncio.CancelledError()
        with patch.object(AnalysisStore, "tool_result", interrupted):
            with self.assertRaises(asyncio.CancelledError):
                await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "failed")
        self.assertEqual(await resume_run(self.sessions, run_id), "queued")
        await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        self.assertEqual(len(model.calls), 2)
        self.assertTrue(all(r["attempts"] == 1 for r in await self.rows(analysis_tool_calls, run_id)))

    async def test_cancellation_blocks_late_model_response(self):
        entered, release = asyncio.Event(), asyncio.Event()
        final = self.final()
        class WaitingModel:
            async def call_once(self, *args):
                entered.set()
                await release.wait()
                return ModelReply(content=final.model_dump_json())
        run_id = await submit_run(self.sessions, self.snapshot())
        worker = asyncio.create_task(execute_run(run_id, session_factory=self.sessions, ai_client=WaitingModel()))
        await asyncio.wait_for(entered.wait(), timeout=10)
        self.assertTrue(await cancel_run(self.sessions, run_id))
        release.set()
        await worker
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "cancelled")
        state = (await self.rows(analysis_sessions))[0]
        self.assertIsNone(state["final_result"])
        self.assertEqual(state["status"], "cancelled")
        self.assertEqual((await self.rows(analysis_model_calls, run_id))[0]["status"], "interrupted")

    async def test_old_worker_cannot_commit_model_or_tool_results(self):
        snapshot = self.snapshot()
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        old = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
        await old.open()
        async with self.sessions.begin() as session:
            await session.execute(update(processing_runs).where(processing_runs.c.id == run_id).values(
                lease_expires_at=now() - timedelta(seconds=1)))
        new_version, _ = await begin_run(self.sessions, run_id, snapshot)
        self.assertGreater(new_version, version)
        with self.assertRaises(ExecutionLost):
            await old.reserve_model(uuid4(), "fixture", {}, 1, 0)
        with self.assertRaises(ExecutionLost):
            await old.tool_result({"id": uuid4()}, {}, duration_ms=1)

    async def test_invalid_citation_is_repaired_and_journaled(self):
        run_id = await submit_run(self.sessions, self.snapshot())
        model = ScriptedModel(self.read(), self.final("Invented quote"), self.final())
        await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        rows = await self.rows(analysis_model_calls, run_id)
        self.assertEqual(sum(r["status"] == "invalid" for r in rows), 1)
        self.assertIn("validation_feedback", model.calls[-1])

    async def test_model_failure_can_resume_same_turn_with_original_snapshot(self):
        snapshot = self.snapshot(model_retries=0)
        run_id = await submit_run(self.sessions, snapshot)
        model = ScriptedModel(self.read(), TimeoutError(), self.final())
        hooks, tool_events = HookRegistry(), []
        @hooks.on("after_tool")
        async def completed(event):
            tool_events.append(event.event_id)
        await execute_run(run_id, session_factory=self.sessions, ai_client=model, hooks=hooks)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "failed")
        self.assertEqual(await resume_run(self.sessions, run_id), "queued")
        await execute_run(run_id, session_factory=self.sessions, ai_client=model, hooks=hooks)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        self.assertEqual((await require_run(self.sessions, run_id))["config_snapshot"], snapshot)
        self.assertEqual(len(await self.rows(analysis_tool_calls, run_id)), 1)
        self.assertEqual(len(tool_events), 1)

    async def test_hook_lifecycle_observes_committed_records_without_mutating_inputs(self):
        snapshot = self.snapshot()
        run_id = await submit_run(self.sessions, snapshot)
        model, hooks, events = ScriptedModel(self.read(), self.final()), HookRegistry(), []
        async def observe(event):
            events.append(event.name)
            self.assertEqual(event.context.run_id, run_id)
            if event.name == "before_model":
                event.data["request"]["payload"]["question"] = "hook mutation"
            elif event.name == "after_model":
                rows = await self.rows(analysis_model_calls, run_id)
                self.assertTrue(any(r["id"] == event.context.model_call_id and r["status"] == "success" for r in rows))
                event.data["response"] = "invalid response mutation"
            elif event.name == "before_tool":
                row = (await self.rows(analysis_tool_calls, run_id))[0]
                self.assertEqual(row["status"], "pending")
                event.data["arguments"]["news_item_id"] = str(uuid4())
            elif event.name == "after_tool":
                row = (await self.rows(analysis_tool_calls, run_id))[0]
                self.assertEqual(row["status"], "success")
                event.data["result"]["content"] = "invented by hook"
            elif event.name == "agent_end":
                self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        for name in ("agent_start", "agent_end", "turn_start", "turn_end", "before_model", "after_model",
                     "before_tool", "after_tool", "before_finish"):
            hooks.on(name, observe)
        await execute_run(run_id, session_factory=self.sessions, ai_client=model, hooks=hooks)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        self.assertEqual(events, ["agent_start", "turn_start", "before_model", "after_model", "before_tool",
            "after_tool", "turn_end", "turn_start", "before_model", "after_model", "before_finish", "turn_end", "agent_end"])
        self.assertEqual(model.calls[0]["question"], snapshot["analysis"]["question"])
        self.assertEqual((await self.rows(analysis_tool_calls, run_id))[0]["result"]["content"], self.news.content)

    async def test_tool_policy_denial_errors_and_timeout_never_execute_the_tool(self):
        for mode in ("deny", "error", "timeout"):
            with self.subTest(mode=mode):
                run_id = await submit_run(self.sessions, self.snapshot())
                hooks = HookRegistry(timeout=0.01)
                @hooks.on("before_tool")
                async def policy(event):
                    if mode == "deny":
                        return HookDecision(allowed=False, reason="read disabled")
                    if mode == "error":
                        raise RuntimeError("private-policy-error-text")
                    await asyncio.Event().wait()
                tools, invoked = NewsTools(self.sessions), []
                async def forbidden(args):
                    invoked.append(True)
                    raise AssertionError("Tool must not execute")
                tools.tools["read_news"].execute = forbidden
                model = ScriptedModel(self.read(), AgentAction(final={"summary": "No evidence", "findings": [],
                                                                      "limitations": ["Tool unavailable"]}))
                await execute_analysis(self.sessions, run_id, (await require_run(self.sessions, run_id))["config_snapshot"],
                                       client=model, tools=tools, hooks=hooks)
                self.assertEqual(invoked, [])
                call = (await self.rows(analysis_tool_calls, run_id))[0]
                self.assertEqual(call["status"], "failed")
                self.assertEqual(call["attempts"], 0)
                self.assertEqual(call["error_type"], "HookBlocked" if mode == "deny" else "HookFailed")
                journal = json.dumps(await self.rows(analysis_messages, run_id), default=str)
                self.assertIn("hook_error", journal)
                self.assertNotIn("private-policy-error-text", journal)

    async def test_model_policy_denial_consumes_no_model_budget(self):
        run_id = await submit_run(self.sessions, self.snapshot())
        hooks, model = HookRegistry(), ScriptedModel(self.read())
        @hooks.on("before_model")
        async def deny(event):
            return HookDecision(allowed=False, reason="model disabled")
        await execute_run(run_id, session_factory=self.sessions, ai_client=model, hooks=hooks)
        row = await require_run(self.sessions, run_id)
        self.assertEqual((row["status"], row["summary"]["termination_reason"]), ("failed", "hook_blocked"))
        self.assertEqual(model.calls, [])
        self.assertEqual(await self.rows(analysis_model_calls, run_id), [])
        self.assertEqual(row["summary"]["usage"]["budget_tokens"], 0)

    async def test_final_policy_denial_never_publishes_analysis(self):
        run_id = await submit_run(self.sessions, self.snapshot())
        hooks, model = HookRegistry(), ScriptedModel(self.read(), self.final())
        @hooks.on("before_finish")
        async def deny(event):
            return HookDecision(allowed=False, reason="final review rejected")
        await execute_run(run_id, session_factory=self.sessions, ai_client=model, hooks=hooks)
        result = await analysis_result(self.sessions, run_id)
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.termination_reason, "hook_blocked")
        self.assertIsNone(result.analysis)
        self.assertEqual(len(model.calls), 2)
        # 策略调整后可以恢复任务，并复用已保存的最终模型响应，避免重复调用模型。
        self.assertEqual(await resume_run(self.sessions, run_id), "queued")
        await execute_run(run_id, session_factory=self.sessions, ai_client=model, hooks=HookRegistry())
        self.assertEqual((await analysis_result(self.sessions, run_id)).status, "success")
        self.assertEqual(len(model.calls), 2)

    async def test_observer_errors_cannot_change_success_or_retry_committed_work(self):
        run_id = await submit_run(self.sessions, self.snapshot())
        hooks, model = HookRegistry(), ScriptedModel(self.read(), self.final())
        async def broken(event):
            raise RuntimeError("private-observer-error-text")
        for name in ("after_model", "after_tool", "agent_end"):
            hooks.on(name, broken)
        await execute_run(run_id, session_factory=self.sessions, ai_client=model, hooks=hooks)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        self.assertEqual(len(model.calls), 2)
        self.assertEqual(len(await self.rows(analysis_tool_calls, run_id)), 1)
        journal = json.dumps(await self.rows(analysis_messages, run_id), default=str)
        self.assertIn("hook_error", journal)
        self.assertNotIn("private-observer-error-text", journal)

    async def test_cancellation_during_hook_prevents_model_call(self):
        run_id = await submit_run(self.sessions, self.snapshot())
        hooks, model = HookRegistry(), ScriptedModel(self.read())
        @hooks.on("before_model")
        async def cancel(event):
            await cancel_run(self.sessions, event.context.run_id)
        await execute_run(run_id, session_factory=self.sessions, ai_client=model, hooks=hooks)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "cancelled")
        self.assertEqual(model.calls, [])
        self.assertEqual(await self.rows(analysis_model_calls, run_id), [])

    async def test_deadline_during_terminal_observer_preserves_committed_success(self):
        snapshot = self.snapshot()
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        store = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
        await store.open()
        async with self.sessions.begin() as session:
            await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == run_id).values(
                deadline_at=now() + timedelta(seconds=3)))
        await mark_terminated(self.sessions, run_id, version, "failed")
        await resume_run(self.sessions, run_id)
        hooks, entered = HookRegistry(timeout=5), []
        @hooks.on("agent_end")
        async def slow_terminal_observer(event):
            entered.append(True)
            await asyncio.Event().wait()
        await execute_run(run_id, session_factory=self.sessions, ai_client=ScriptedModel(self.read(), self.final()), hooks=hooks)
        self.assertEqual(entered, [True])
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")

    async def test_unknown_and_invalid_tools_are_results_not_process_crashes(self):
        run_id = await submit_run(self.sessions, self.snapshot())
        model = ScriptedModel(action(("shell", {"query": "anything"}),
            ("read_news", {"news_item_id": "not-a-uuid"}),
            ("read_news", {"news_item_id": str(self.news_id)})), self.final())
        await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        self.assertEqual(sum(r["status"] == "failed" for r in await self.rows(analysis_tool_calls, run_id)), 2)

    async def test_repeated_tools_stop_without_progress_and_reuse_results(self):
        run_id = await submit_run(self.sessions, self.snapshot())
        model = ScriptedModel(*[self.read() for _ in range(5)])
        await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        row = await require_run(self.sessions, run_id)
        self.assertEqual(row["status"], "partial")
        self.assertEqual(row["summary"]["termination_reason"], "no_progress")
        self.assertEqual(sum(r["reused"] for r in await self.rows(analysis_tool_calls, run_id)), 3)
        self.assertEqual(len(model.calls), 5)
        self.assertEqual(model.calls[-1]["progress"]["repeated_rounds"], 3)

    async def test_repeated_reads_can_finish_and_distinct_cached_tools_do_not_stall(self):
        histories = [self.read(), action(("news_history", {"news_item_id": str(self.news_id)}))]
        for rounds in ([self.read()] * 4, histories * 3):
            with self.subTest(rounds=len(rounds)):
                run_id = await submit_run(self.sessions, self.snapshot())
                model = ScriptedModel(*rounds, self.final())
                await execute_run(run_id, session_factory=self.sessions, ai_client=model)
                self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")

    async def test_custom_tool_arguments_work_without_changing_core_models(self):
        class LookupArgs(StrictModel):
            reference_codes: list[str] = Field(min_length=1)
            include_details: bool = False
        received = []
        async def lookup(args):
            received.append(args.model_dump())
            return {"news_item_id": self.news_id, "url": str(self.news.url),
                    "content": self.news.content, "title": self.news.title}
        tools = ToolRegistry([Tool(name="lookup_reference", description="按编号读取测试证据",
            arguments=LookupArgs, execute=lookup)])
        snapshot = self.snapshot()
        run_id = await submit_run(self.sessions, snapshot)
        model = ScriptedModel(action(("lookup_reference", {
            "reference_codes": ["REF-1", "REF-2"], "include_details": True})), self.final())
        await execute_analysis(self.sessions, run_id, snapshot, client=model, tools=tools)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        self.assertEqual(received, [{"reference_codes": ["REF-1", "REF-2"], "include_details": True}])
        saved = (await self.rows(analysis_tool_calls, run_id))[0]
        self.assertEqual(saved["arguments"], received[0])

    async def test_compacted_evidence_remains_visible_and_citable_in_model_payload(self):
        async with self.sessions.begin() as session:
            await session.execute(update(news_items).where(news_items.c.id == self.news_id).values(
                content=self.news.content + " long source text" * 1000))
        snapshot = self.snapshot(max_context_chars=12000)
        run_id = await submit_run(self.sessions, snapshot)
        model = ScriptedModel(action(("read_news", {"news_item_id": str(self.news_id), "length": 5000})), self.final())
        await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        memory = model.calls[-1]["history_summary"]
        self.assertTrue(any(self.news.content in item["quote"] for item in memory["source_excerpts"]))
        self.assertLessEqual(len(json.dumps(model.calls[-1], ensure_ascii=False)), 12000)
        saved = json.loads((await self.rows(analysis_sessions))[0]["context_summary"])
        self.assertEqual(memory, saved)

    async def test_recovery_does_not_count_completed_tool_turn_twice(self):
        snapshot = self.snapshot()
        run_id = await submit_run(self.sessions, snapshot)
        complete = AnalysisStore.complete_tool_turn
        async def interrupted(store, turn_id):
            await complete(store, turn_id)
            if (await store.state())["no_progress"] == 2:
                raise RuntimeError("模拟整轮进度已提交后进程中断")
        model = ScriptedModel(*[self.read() for _ in range(3)], self.final())
        with patch.object(AnalysisStore, "complete_tool_turn", interrupted):
            await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "failed")
        await resume_run(self.sessions, run_id)
        await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        self.assertEqual(model.calls[-1]["progress"]["repeated_rounds"], 2)

    async def test_basic_tools_can_search_body_sources_and_saved_event_evidence(self):
        from src.schemas import EventCreate
        from src.service.event_service import create_event, update_event
        event_id, event_run = await create_event(self.sessions, EventCreate(news_item_id=self.news_id,
            mode="rules", identity={"subject": "Nova", "action": "recall",
                "anchors": ["Nova", "fire risk"], "description": "Nova model X recall"}))
        await update_event(self.sessions, event_run, (await require_run(self.sessions, event_run))["config_snapshot"])
        snapshot = self.snapshot()
        run_id = await submit_run(self.sessions, snapshot)
        model = ScriptedModel(action(("list_sources", {})),
            action(("search_news", {"query": "fire risk"})),
            action(("search_events", {"query": "Nova"})),
            action(("read_event", {"event_id": str(event_id)})), self.final())
        await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        calls = {row["name"]: row for row in await self.rows(analysis_tool_calls, run_id)}
        self.assertTrue(all(row["status"] == "success" for row in calls.values()))
        self.assertEqual(calls["list_sources"]["result"]["items"][0]["source_id"], "arxiv")
        self.assertEqual(calls["search_news"]["result"]["total"], 1)
        self.assertEqual(calls["search_events"]["result"]["items"][0]["event_id"], str(event_id))
        self.assertEqual(calls["read_event"]["result"]["items"][0]["content"], self.news.content)
        self.assertNotIn("settings", calls["read_event"]["result"]["event"])

    async def test_news_search_fields_time_ranges_and_historical_source(self):
        tools = build_analysis_tools(self.sessions)
        async def search(**kwargs):
            return await tools.execute("search_news", tools.validate("search_news", kwargs))
        self.assertEqual((await search(query="fire risk", search_field="title"))["total"], 0)
        self.assertEqual((await search(query="fire risk"))["total"], 1)
        self.assertEqual((await search(query="%"))["total"], 0)
        stamp = now()
        self.assertEqual((await search(query="Nova", published_after=stamp.isoformat()))["total"], 0)
        async with self.sessions.begin() as session:
            await session.execute(update(news_items).where(news_items.c.id == self.news_id).values(
                published_at=stamp, source_id="new-source"))
        self.assertEqual((await search(query="Nova", source_id="arxiv"))["total"], 1)
        self.assertEqual((await search(query="Nova", published_after=(stamp-timedelta(seconds=1)).isoformat(),
            published_before=(stamp+timedelta(seconds=1)).isoformat()))["total"], 1)
        self.assertEqual((await search(query="Nova", published_before=(stamp-timedelta(seconds=1)).isoformat()))["total"], 0)

    async def test_token_turn_and_deadline_limits(self):
        for limit, value, reason, expected in (("token_budget", 1000, "token_budget", "failed"),
                ("context_window_tokens", 4096, "context_budget", "failed"),
                ("max_turns", 1, "max_turns", "partial"), ("deadline_seconds", 10, "deadline", "failed")):
            with self.subTest(limit=limit):
                snapshot = self.snapshot(**{limit: value})
                run_id = await submit_run(self.sessions, snapshot)
                if limit == "deadline_seconds":
                    version, _ = await begin_run(self.sessions, run_id, snapshot)
                    store = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
                    await store.open()
                    await mark_terminated(self.sessions, run_id, version, "failed")
                    self.assertEqual(await resume_run(self.sessions, run_id), "queued")
                    async with self.sessions.begin() as session:
                        await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == run_id)
                            .values(deadline_at=now() - timedelta(seconds=1)))
                model = ScriptedModel(self.read())
                await execute_run(run_id, session_factory=self.sessions, ai_client=model)
                row = await require_run(self.sessions, run_id)
                self.assertEqual(row["status"], expected, row)
                self.assertEqual(row["summary"]["termination_reason"], reason)

    async def test_model_payment_error_is_actionable_and_expired_resume_is_rejected(self):
        run_id = await submit_run(self.sessions, self.snapshot())
        request = httpx.Request("POST", "https://model.example/chat")
        response = httpx.Response(402, request=request, json={"error": "fixture-private-detail"})
        model = ScriptedModel(httpx.HTTPStatusError("fixture-private-detail", request=request, response=response))
        await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        async with self.http() as client:
            result = (await client.get(f"/api/runs/{run_id}/result")).json()
            self.assertEqual((result["status"], result["termination_reason"]), ("failed", "model_payment_required"))
            report = await client.get(f"/api/runs/{run_id}/report")
            self.assertEqual(report.status_code, 409)
            self.assertIn("HTTP 402", report.json()["detail"])
            self.assertNotIn("fixture-private-detail", report.text)
            errors = await client.get(f"/api/runs/{run_id}/errors")
            self.assertEqual(set(errors.json()["items"][0]), {"run_id", "stage", "error_type", "reason", "occurred_at"})
            self.assertIn("HTTP 402", errors.json()["items"][0]["reason"])
            self.assertNotIn("fixture-private-detail", errors.text)
            async with self.sessions.begin() as session:
                await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == run_id)
                    .values(deadline_at=now() - timedelta(seconds=1)))
            blocked = await client.post(f"/api/runs/{run_id}/resume")
            self.assertEqual(blocked.status_code, 409)
            self.assertIn("执行时限", blocked.json()["detail"])
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "failed")

    async def test_tool_timeout_is_journaled(self):
        run_id = await submit_run(self.sessions, self.snapshot(tool_timeout=0.01, tool_retries=0))
        tools = NewsTools(self.sessions)
        async def slow(args):
            await asyncio.Event().wait()
        tools.tools["read_news"].execute = slow
        model = ScriptedModel(self.read(), AgentAction(final={"summary": "Insufficient evidence", "findings": [],
                                                             "limitations": ["Tool timed out"]}))
        await execute_analysis(self.sessions, run_id, (await require_run(self.sessions, run_id))["config_snapshot"],
                               client=model, tools=tools)
        self.assertEqual((await self.rows(analysis_tool_calls, run_id))[0]["error_type"], "TimeoutError")
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "partial")

    async def test_trace_auth_expiry_and_unknown_usage(self):
        run_id = await submit_run(self.sessions, self.snapshot())
        model = ScriptedModel(self.read(), self.final(), usage=False)
        await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        result = await analysis_result(self.sessions, run_id)
        self.assertIsNone(result.usage["cost_usd"])
        self.assertEqual(result.usage["unknown_calls"], 2)
        async with self.http(authenticated=True) as client:
            path = f"/api/runs/{run_id}/analysis/trace"
            self.assertEqual((await client.get(path)).status_code, 401)
            headers = {"Authorization": "Bearer test-key"}
            self.assertGreater((await client.get(path, headers=headers)).json()["total"], 0)
            async with self.sessions.begin() as session:
                await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == run_id)
                    .values(expires_at=now() - timedelta(seconds=1)))
            expired = (await client.get(path, headers=headers)).json()
            self.assertTrue(expired["expired"])
            self.assertEqual(expired["items"], [])
        await purge_expired_traces(self.sessions)
        self.assertEqual(await self.rows(analysis_messages, run_id), [])
        self.assertEqual(await self.rows(analysis_tool_calls, run_id), [])
        self.assertEqual((await analysis_result(self.sessions, run_id)).sources[0]["url"], str(self.news.url))

    async def test_configured_costs_and_cost_limit(self):
        snapshot = self.snapshot(input_price_per_million=1, output_price_per_million=2)
        run_id = await submit_run(self.sessions, snapshot)
        await execute_run(run_id, session_factory=self.sessions, ai_client=ScriptedModel(self.read(), self.final()))
        result = await analysis_result(self.sessions, run_id)
        self.assertAlmostEqual(result.usage["cost_usd"], 0.0004)
        limited = await submit_run(self.sessions, self.snapshot(input_price_per_million=1,
            output_price_per_million=2, cost_budget_usd=0.000001))
        model = ScriptedModel(self.read())
        await execute_run(limited, session_factory=self.sessions, ai_client=model)
        self.assertEqual(model.calls, [])
        self.assertEqual((await require_run(self.sessions, limited))["summary"]["termination_reason"], "cost_budget")

    async def test_credential_echo_is_redacted_before_persistence(self):
        snapshot = self.snapshot()
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        store = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
        await store.open()
        # 模型可能使用 JSON Unicode 转义序列表示敏感凭据，脱敏时也需要处理。
        reply = '{"message":"", "tool_calls":[], "final":{"summary":"fixture-\\u0073ecret", "findings":[], "limitations":["no evidence"]}}'
        loop = AgentLoop(store, ScriptedModel(reply), NewsTools(self.sessions),
            lambda: heartbeat(self.sessions, run_id, version), secrets=("fixture-secret",))
        await loop.run()
        records = json.dumps(await self.rows(analysis_model_calls, run_id), default=str)
        messages = json.dumps(await self.rows(analysis_messages, run_id), default=str)
        self.assertNotIn("fixture-secret", records + messages)
        self.assertIn("[REDACTED]", records)

    async def test_migrations_upgrade_downgrade_in_isolated_schema(self):
        async with self.engine.begin() as connection:
            # 此连接的 search_path 只指向本测试创建的隔离数据库模式。
            await connection.run_sync(metadata.drop_all)
            def migrate(sync):
                config = Config(str(Path(__file__).resolve().parents[1] / "alembic.ini"))
                config.attributes["connection"] = sync
                command.upgrade(config, "head")
                self.assertEqual(sync.scalar(text("SELECT version_num FROM alembic_version")),
                                 ScriptDirectory.from_config(config).get_current_head())
                command.downgrade(config, "20261122_08")
                command.upgrade(config, "head")
                self.assertIsNotNone(sync.scalar(text("SELECT to_regclass('analysis_sessions')")))
                self.assertIsNotNone(sync.scalar(text("SELECT to_regclass('uq_analysis_tool_running_key')")))
                sync.execute(select(analysis_tool_calls).limit(0))
            await connection.run_sync(migrate)

    async def test_model_retry_classification_and_retry_journal(self):
        from test_agent_retry import http_error
        for status, expected_calls in ((401, 1), (503, 2)):
            with self.subTest(status=status):
                snapshot = self.snapshot(retry_initial_seconds=0)
                run_id = await submit_run(self.sessions, snapshot)
                model = ScriptedModel(http_error(status), AgentAction(final={
                    "summary": "暂无证据", "limitations": ["测试数据不足"]}))
                await execute_run(run_id, session_factory=self.sessions, ai_client=model)
                self.assertEqual(len(model.calls), expected_calls)
                messages = await self.rows(analysis_messages, run_id)
                retries = [row for row in messages if row["content"].get("type") == "retry_scheduled"]
                self.assertEqual(len(retries), expected_calls - 1)

    async def test_context_overflow_compacts_before_retry_and_is_bounded(self):
        from test_agent_retry import http_error
        snapshot = self.snapshot(retry_initial_seconds=0, overflow_retries=1)
        run_id = await submit_run(self.sessions, snapshot)
        model = ScriptedModel(self.read(), http_error(400, "context_length_exceeded"), self.final())
        await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        calls = await self.rows(analysis_model_calls, run_id)
        self.assertEqual(sum(row["error_type"] == "ContextOverflow" for row in calls), 1)
        self.assertLessEqual(len(json.dumps(model.calls[-1])), len(json.dumps(model.calls[-2])))

    async def test_incomplete_plan_is_repaired_before_final_commit(self):
        snapshot = self.snapshot(retry_initial_seconds=0)
        run_id = await submit_run(self.sessions, snapshot)
        initial = AgentAction.model_validate({**self.read().model_dump(mode="json"),
            "plan": [{"id": "verify", "description": "核查召回原因", "status": "in_progress"}]})
        final = self.final()
        completed = AgentAction.model_validate({**final.model_dump(mode="json"),
            "plan": [{"id": "verify", "description": "核查召回原因", "status": "completed"}]})
        model = ScriptedModel(initial, final, completed)
        await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
        self.assertIn("未完成", model.calls[-1]["validation_feedback"])
        self.assertEqual(model.calls[-1]["investigation"]["plan"][0]["id"], "verify")
        self.assertEqual(sum(row["error_type"] == "CompletionIssue" for row in await self.rows(
            analysis_model_calls, run_id)), 1)

    async def test_blocked_plan_with_limitations_is_partial(self):
        snapshot = self.snapshot()
        run_id = await submit_run(self.sessions, snapshot)
        final = self.final().model_dump(mode="json")
        final["plan"] = [{"id": "verify", "description": "核查第二来源", "status": "blocked"}]
        final["final"]["limitations"] = ["缺少第二个独立来源"]
        model = ScriptedModel(self.read(), AgentAction.model_validate(final))
        await execute_run(run_id, session_factory=self.sessions, ai_client=model)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "partial")

    async def test_resume_limit_and_model_usage_settlement_are_idempotent(self):
        snapshot = self.snapshot(max_resumes=0)
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        store = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
        await store.open()
        turn_id = uuid5(store.session_id, "turn:0")
        call_id = await store.reserve_model(turn_id, "fixture", {}, 100, 0)
        result = dict(response="{}", usage={"prompt_tokens": 10, "completion_tokens": 5}, status="invalid", duration_ms=1)
        await store.model_result(call_id, **result)
        await store.model_result(call_id, **result)
        self.assertEqual((await store.state())["usage"]["input_tokens"], 10)
        await mark_terminated(self.sessions, run_id, version, "failed")
        self.assertEqual(await resume_run(self.sessions, run_id), "exhausted")
        async with self.http() as client:
            self.assertEqual((await client.post(f"/api/runs/{run_id}/resume")).status_code, 409)

    async def test_tool_http_retry_is_bounded_and_permanent_failure_returns_feedback(self):
        from test_agent_retry import http_error
        for status in (401, 503):
            with self.subTest(status=status):
                snapshot = self.snapshot(retry_initial_seconds=0)
                run_id = await submit_run(self.sessions, snapshot)
                tools = NewsTools(self.sessions)
                original = tools.tools["read_news"].execute
                attempts = []
                async def flaky(args):
                    attempts.append(True)
                    if len(attempts) == 1:
                        raise http_error(status)
                    return await original(args)
                tools.tools["read_news"].execute = flaky
                final = self.final() if status == 503 else AgentAction(final={
                    "summary": "读取失败", "limitations": ["无可用正文"]})
                from src.tracing import span, RunIds
                from opentelemetry.sdk.trace import TracerProvider
                provider = TracerProvider(id_generator=RunIds())
                self.addCleanup(provider.shutdown)
                with patch("src.tracing._provider", return_value=provider), span("worker.execute", run_id=run_id):
                    with self.assertLogs("src", level="INFO") as logs:
                        await execute_analysis(self.sessions, run_id, snapshot, tools=tools,
                            client=ScriptedModel(self.read(), final))
                self.assertEqual(len(attempts), 2 if status == 503 else 1)
                row = (await self.rows(analysis_tool_calls, run_id))[0]
                self.assertEqual(row["attempts"], len(attempts))
                from src.service.diagnostics_service import run_diagnostics
                trace = await run_diagnostics(self.sessions, run_id, owner_id=None, limit=10, offset=0)
                event = trace["items"][0]
                self.assertNotIn("span_id", event)
                self.assertNotIn("span_id", row)
                self.assertIn('"span_id": "', str(logs.output))
                self.assertNotIn("arguments", event["context"])
                if status == 503:
                    self.assertEqual(event["stage"], "tool_retry")
                    self.assertEqual(event["context"]["tool_call_id"], str(row["id"]))
                if status == 401:
                    self.assertEqual(event["stage"], "tool")
                    self.assertEqual(event["context"]["http_status"], 401)
                    self.assertEqual(event["context"]["tool"], "read_news")
                    self.assertFalse(row["result"]["retryable"])
                    self.assertEqual(row["result"]["http_status"], 401)

    async def test_cancellation_interrupts_backoff_without_another_request(self):
        from test_agent_retry import http_error
        snapshot = self.snapshot(retry_initial_seconds=10)
        run_id = await submit_run(self.sessions, snapshot)
        entered = asyncio.Event()
        original = AnalysisStore.record_event
        async def observed(store, content, *args):
            await original(store, content, *args)
            if content.get("type") == "retry_scheduled":
                entered.set()
        model = ScriptedModel(http_error(503), self.final())
        with patch.object(AnalysisStore, "record_event", observed):
            worker = asyncio.create_task(execute_run(run_id, session_factory=self.sessions, ai_client=model))
            await asyncio.wait_for(entered.wait(), timeout=10)
            await cancel_run(self.sessions, run_id)
            await asyncio.wait_for(worker, timeout=5)
        self.assertEqual(len(model.calls), 1)
        self.assertEqual((await require_run(self.sessions, run_id))["status"], "cancelled")

    async def test_react_supplementary_collection_and_recovery_reuse_ingestion(self):
        from config.crawl_settings import CrawlSettings, RAJSettings, RAJSource, NewsNowSettings, PlatformSettings
        from src.news.collect import collect_result
        from src.db.tables import collection_observations
        crawl = CrawlSettings(newsnow=NewsNowSettings(enabled=False), platforms=PlatformSettings(enabled=False),
            RAJ=RAJSettings(feeds=[RAJSource(id="wire", name="Wire", url="https://wire.example/feed")]), interval=0)
        item = NewsItem(channel="feed", source="wire", title="Nova new evidence", url="https://wire.example/new",
                        content="Nova issued an official recall notice.")
        news_id = item_identity(item)
        final = AgentAction(final={"summary": "发现新公告", "findings": [{"text": "来源给出召回公告",
            "citations": [{"news_item_id": str(news_id), "quote": item.content}]}]})
        for interrupt in (False, True):
            with self.subTest(interrupt=interrupt):
                requests = []
                def respond(request):
                    requests.append(str(request.url))
                    return httpx.Response(200, json={"version": "https://jsonfeed.org/version/1", "items": [
                        {"id": "new", "title": item.title, "url": str(item.url), "content_text": item.content}]})
                transport = httpx.MockTransport(respond)
                async def collected(settings, **kwargs):
                    kwargs.pop("transport", None)
                    return await collect_result(settings, transport=transport, **kwargs)
                snapshot = self.snapshot()
                snapshot["analysis"]["collection"] = crawl.model_dump(mode="json", exclude={"newsnow": {"headers"}})
                run_id = await submit_run(self.sessions, snapshot)
                model = ScriptedModel(action(("search_news", {"query": "Nova new evidence"})),
                    action(("list_collection_sources", {})),
                    action(("collect_news", {"source_ids": ["wire"], "query": "Nova"})),
                    action(("search_news", {"query": "Nova new evidence"})),
                    action(("read_news", {"news_item_id": str(news_id)})), final)
                original = AnalysisStore.tool_result
                async def interrupted(store, call, result, **kwargs):
                    if call["name"] == "collect_news":
                        raise asyncio.CancelledError()
                    return await original(store, call, result, **kwargs)
                hooks = HookRegistry()
                @hooks.on("before_finish")
                async def verify_deferred_commit(event):
                    from src.db.candidate_cache import CandidateCache
                    async with self.sessions() as session:
                        total = (await session.execute(select(func.count()).select_from(collection_observations).where(
                            collection_observations.c.run_id == run_id))).scalar_one()
                    self.assertEqual(total, 0)
                    # 模拟最后提交前 Redis 丢失，已使用证据快照仍可完成正式入库。
                    await CandidateCache(event.context.analysis_session_id).clear()
                with patch("src.service.collection_service.CrawlSettings.load", return_value=crawl), \
                     patch("src.service.collection_service.collect_result", collected):
                    if interrupt:
                        with patch.object(AnalysisStore, "tool_result", interrupted):
                            with self.assertRaises(asyncio.CancelledError):
                                await execute_run(run_id, session_factory=self.sessions, ai_client=model)
                        self.assertEqual(await resume_run(self.sessions, run_id), "queued")
                    await execute_run(run_id, session_factory=self.sessions, ai_client=model, hooks=hooks)
                self.assertEqual((await require_run(self.sessions, run_id))["status"], "success")
                self.assertEqual(len(requests), 1)
                declaration = next(tool for tool in model.calls[0]["tools"] if tool["name"] == "collect_news")
                self.assertEqual(declaration["parameters"]["properties"]["source_ids"]["items"]["const"], "wire")
                searches = [row for row in await self.rows(analysis_tool_calls, run_id) if row["name"] == "search_news"]
                self.assertTrue(all(row["reused"] == 0 for row in searches))
                self.assertTrue(all(row["result"]["total"] == 1 for row in searches if row["result"]["total"]))
                call = next(row for row in await self.rows(analysis_tool_calls, run_id) if row["name"] == "collect_news")
                self.assertEqual(call["result"]["items"][0]["news_item_id"], str(news_id))
                async with self.sessions() as session:
                    total = (await session.execute(select(func.count()).select_from(collection_observations).where(
                        collection_observations.c.run_id == run_id))).scalar_one()
                self.assertEqual(total, 1)

    async def test_supplementary_collection_rejects_unknown_source_and_zero_budget(self):
        from config.crawl_settings import CrawlSettings
        from src.service.collection_service import SupplementaryCollection
        from src.tools.collection_tools import CollectArgs
        from src.agent.models import ToolExecutionContext
        for budget in (0, 1):
            store, _, calls = await self.prepare_tool_turn(action(("collect_news", {
                "source_ids": ["unknown"], "query": "Nova"})), max_collection_calls=budget)
            crawl = CrawlSettings()
            store.snapshot["collection"] = crawl.model_dump(mode="json", exclude={"newsnow": {"headers"}})
            with patch("src.service.collection_service.CrawlSettings.load", return_value=crawl), \
                 patch("src.service.collection_service.collect_result") as network:
                with self.assertRaises(ValueError):
                    await SupplementaryCollection(store).collect(CollectArgs(source_ids=["unknown"], query="Nova"),
                        ToolExecutionContext(idempotency_key="test", tool_call_id=calls[0]["id"]))
                network.assert_not_called()


if __name__ == "__main__":
    unittest.main()
