"""分层上下文管理：轻量压缩、归档回读、整批主动压缩与溢出恢复。"""
import json
import asyncio
import unittest
from unittest.mock import patch
from uuid import uuid4
from sqlalchemy import insert, update

from src.analysis.agent.context import history_groups, micro_compact, prune_context, token_bound
from src.analysis.agent.loop import AgentLoop
from src.analysis.agent.models import AgentAction, AgentLimit, StrictModel
from src.analysis.agent.tools import Tool, ToolRegistry
from src.analysis.store import AnalysisStore
from src.db.tables import analysis_messages, analysis_tool_calls, processing_runs, users
from src.db.database import ExecutionLost, now
from src.analysis.checkpoint import AgentCheckpoint, CheckpointCorrupt, CheckpointSettings
from src.analysis.agent.privacy import redact_context
from src.analysis.service import analysis_result, build_analysis_tools
from src.tasks.runs import begin_run, heartbeat, submit_run
import tests.analysis.test_agent_conversation as conversation
import tests.analysis.test_agent_loop as fixtures


class MicroCompactTests(unittest.IsolatedAsyncioTestCase):
    def test_credential_fields_and_bearer_values_are_redacted_without_changing_fact_text(self):
        value = {"api_key": "key", "nested": {"Authorization": "Bearer new-secret", "password": "password"},
                 "text": "A verified fact.", "token_count": 123, "header": "Bearer rotated-key", "known": "key-value"}
        safe = redact_context(value, ("key-value",))
        self.assertEqual(safe["text"], value["text"])
        self.assertEqual(safe["token_count"], 123)
        for secret in ("new-secret", "rotated-key", "key-value", '"password": "password"'):
            self.assertNotIn(secret, json.dumps(safe))

    async def test_old_results_are_recoverable_recent_and_unseen_results_stay_intact(self):
        history = []
        for index in range(7):
            history.extend([{"role": "assistant", "content": {"tool_calls": [{"name": "read", "arguments": {"i": index}}]}},
                {"role": "tool", "content": {"name": "read", "result": {"text": str(index) * 3000}}}])
        original = json.dumps(history)
        archived = []
        async def archive(kind, value):
            archived.append(value)
            return f"archive-{len(archived)}"
        compacted, removed = await micro_compact(history, archive, keep_recent=3)
        self.assertEqual(len(archived), 3)
        self.assertEqual(len(removed), 3)
        self.assertEqual(json.dumps(history), original)
        self.assertEqual(compacted[7:], history[7:])
        self.assertEqual(compacted[1]["content"]["result"]["context_archive"], "archive-1")
        self.assertLess(token_bound(compacted), token_bound(history))

    async def test_new_tool_batch_is_bounded_with_previews_and_recovery_references(self):
        history = [{"role": "assistant", "content": {"tool_calls": [{"name": "read"}]}}]
        history += [{"role": "tool", "content": {"name": "read", "result": {"text": "x" * 6000}}} for _ in range(4)]
        async def archive(kind, value):
            return "recoverable-reference"
        compacted, _ = await micro_compact(history, archive, new_result_budget=6000)
        self.assertTrue(all(m["content"]["result"].get("preview") for m in compacted[1:]))
        self.assertLess(token_bound(compacted), 6000)

    def test_pruning_never_splits_a_tool_batch(self):
        history = [{"role": "user", "content": {"question": "current question"}}]
        for index in range(6):
            history.extend([{"role": "assistant", "content": {"tool_calls": [{"name": f"read-{index}"}]}},
                            {"role": "tool", "content": {"name": f"read-{index}", "result": {"text": "x" * 500}}}])
        kept, _, _ = prune_context(history, 2200, "current question")
        groups = history_groups(kept)
        self.assertTrue(all(len(group) == 2 for group in groups if group[0]["role"] == "assistant"))
        self.assertFalse(any(group[0]["role"] == "tool" for group in groups))
        self.assertIn(history[0], kept)
        self.assertIn(history[-1], kept)


class ContextRuntimeTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = conversation.ConversationTests.asyncSetUp
    asyncTearDown = conversation.ConversationTests.asyncTearDown
    snapshot = fixtures.AgentPostgresTests.snapshot
    read = fixtures.AgentPostgresTests.read
    final = fixtures.AgentPostgresTests.final
    rows = fixtures.AgentPostgresTests.rows

    async def active(self, **limits):
        snapshot = self.snapshot(**limits)
        snapshot["analysis"].update(checkpoint_protocol="redis_v1", context_protocol="threshold_v2")
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        store = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
        await store.open()
        return store

    async def test_cross_account_archive_read_is_denied_even_with_same_event_root(self):
        alice, bob = uuid4(), uuid4()
        async with self.sessions.begin() as session:
            await session.execute(insert(users), [{"id": alice, "username": "archive-alice", "password_hash": "unused", "created_at": now()},
                                                 {"id": bob, "username": "archive-bob", "password_hash": "unused", "created_at": now()}])
        owner, other = await self.active(), await self.active()
        async with self.sessions.begin() as session:
            await session.execute(update(processing_runs).where(processing_runs.c.id == owner.run_id).values(owner_id=alice))
            await session.execute(update(processing_runs).where(processing_runs.c.id == other.run_id).values(owner_id=bob))
        reference = await owner.archive_context("tool", {"text": "private evidence", "api_key": "untrusted-secret"})
        other.snapshot["conversation"] = {"root_run_id": str(owner.run_id)}
        with self.assertRaises(ValueError):
            await other.read_context(reference, 0, 100)
        page = await owner.read_context(reference, 0, 5000)
        self.assertIn("private evidence", page["content"])
        self.assertNotIn("untrusted-secret", page["content"])
        for offset, length in ((-1, 100), (0, 5001), (False, 100), (0, 0)):
            with self.assertRaises(ValueError):
                await owner.read_context(reference, offset, length)
        events = [m["content"] for m in await self.rows(analysis_messages, owner.run_id) if m["role"] == "event"]
        self.assertNotIn("private evidence", json.dumps(events))
        self.assertNotIn("untrusted-secret", json.dumps(events))
        self.assertTrue(any(e.get("type") == "context_read" and e.get("status") == "hit" for e in events))

    async def test_stale_execution_cannot_archive_or_read(self):
        store = await self.active()
        reference = await store.archive_context("tool", {"text": "kept"})
        async with self.sessions.begin() as session:
            await session.execute(update(processing_runs).where(processing_runs.c.id == store.run_id).values(execution_version=store.version + 1))
        with self.assertRaises(ExecutionLost):
            await store.archive_context("tool", {"text": "stale write"})
        with self.assertRaises(ExecutionLost):
            await store.read_context(reference, 0, 100)
        async with store.checkpoint.client() as client:
            self.assertEqual(await client.hlen(store.checkpoint.prefix + ":archive"), 1)

    async def test_archive_capacity_is_atomic_idempotent_and_byte_based(self):
        checkpoint = AgentCheckpoint(uuid4())
        self.addAsyncCleanup(checkpoint.clear)
        settings = CheckpointSettings(_env_file=None, max_archive_bytes=1024, max_archive_entry_bytes=900)
        with patch("src.analysis.checkpoint.CheckpointSettings", return_value=settings):
            replies = await asyncio.gather(checkpoint.archive("tool", {"text": "a" * 550}, 60),
                checkpoint.archive("tool", {"text": "b" * 550}, 60), return_exceptions=True)
            self.assertEqual(sum(isinstance(reply, str) for reply in replies), 1)
            self.assertEqual(sum(isinstance(reply, AgentLimit) for reply in replies), 1)
            field = next(reply for reply in replies if isinstance(reply, str))
            original = await checkpoint.read_archive(field)
            self.assertEqual(await checkpoint.archive("tool", original, 60), field)
            async with checkpoint.client() as client:
                await client.delete(checkpoint.prefix + ":archive_bytes")
            await checkpoint.archive("tool", original, 60)
            async with checkpoint.client() as client:
                self.assertEqual(int(await client.get(checkpoint.prefix + ":archive_bytes")), len(json.dumps(original).encode()))
                self.assertEqual(await client.hlen(checkpoint.prefix + ":archive"), 1)
                self.assertGreater(await client.ttl(checkpoint.prefix + ":archive"), 0)
            with self.assertRaisesRegex(AgentLimit, "entry_budget"):
                await checkpoint.archive("tool", {"text": "中" * 350}, 60)

    async def test_corrupt_checkpoint_and_seed_fail_closed(self):
        store = await self.active()
        for suffix, value, method in ((":checkpoint", "private-content: invalid-json", store.checkpoint.load),
                                      (":checkpoint", '{"history":[],"cursor":-1}', store.checkpoint.load),
                                      (":seed", '{"history":[],"usage":0}', store.checkpoint.seed)):
            async with store.checkpoint.client() as client:
                await client.set(store.checkpoint.prefix + suffix, value, ex=60)
            with self.assertRaises(CheckpointCorrupt) as error:
                await method()
            self.assertNotIn("private-content", str(error.exception))

    async def test_state_size_limit_does_not_overwrite_last_valid_checkpoint(self):
        checkpoint = AgentCheckpoint(uuid4())
        self.addAsyncCleanup(checkpoint.clear)
        valid = {"history": [], "memory": {}, "cursor": 0}
        await checkpoint.save(1, valid, 60)
        settings = CheckpointSettings(_env_file=None, max_state_bytes=512)
        with patch("src.analysis.checkpoint.CheckpointSettings", return_value=settings):
            with self.assertRaisesRegex(AgentLimit, "context_state_budget"):
                await checkpoint.save(1, {**valid, "history": [{"role": "user", "content": {"question": "x" * 1000}}]}, 60)
            self.assertEqual(await checkpoint.load(), valid)

    async def test_compression_failure_is_counted_and_does_not_log_input(self):
        from src.analysis.service import analysis_progress
        store = await self.active()
        model = fixtures.ScriptedModel(TimeoutError("provider-private-body"))
        loop = AgentLoop(store, model, build_analysis_tools(self.sessions, store),
            lambda: heartbeat(self.sessions, store.run_id, store.version))
        self.assertIsNone(await loop.compress_context([{"role": "user", "content": {"question": "private-input-text"}}], {}, 3000))
        progress = await analysis_progress(self.sessions, store.run_id, owner_id=None, limit=10, offset=0)
        self.assertEqual(progress["conversation"]["context_activity"]["compression_failures"], 1)
        events = [m["content"] for m in await self.rows(analysis_messages, store.run_id) if m["role"] == "event"]
        self.assertNotIn("private-input-text", json.dumps(events))
        self.assertNotIn("provider-private-body", json.dumps(events))

    async def test_large_output_is_archived_before_preview_and_other_events_cannot_read_it(self):
        store = await self.active(max_tool_chars=1000)
        payload = {"text": "original body " * 1500 + "private-key"}
        async def large(args):
            return payload
        registry = ToolRegistry([Tool(name="large", arguments=StrictModel, description="fixture", execute=large)])
        await fixtures.AgentPostgresTests.save_tool_decision(self, store, AgentAction(tool_calls=[{"name": "large", "arguments": {}}]), registry)
        loop = AgentLoop(store, fixtures.ScriptedModel(), registry,
            lambda: heartbeat(self.sessions, store.run_id, store.version), secrets=("private-key",))
        await loop.execute_tool((await store.pending_tools())[0])
        saved = (await self.rows(analysis_tool_calls, store.run_id))[0]["result"]
        reference = saved["context_archive"]
        pages, offset = [], 0
        while offset is not None:
            page = await store.read_context(reference, offset, 5000)
            pages.append(page["content"])
            offset = page["next_offset"]
        raw = json.loads("".join(pages))
        self.assertEqual(raw["text"], payload["text"].replace("private-key", "[REDACTED]"))
        other = await self.active()
        with self.assertRaisesRegex(ValueError, "当前事件"):
            await other.read_context(reference, 0, 100)
        with self.assertRaises(ValueError):
            await store.read_context("../untrusted-path", 0, 100)

    async def test_micro_compaction_avoids_llm_summary_when_recoverable_output_is_enough(self):
        store = await self.active()
        async with store.transaction() as session:
            for index in range(8):
                await store.message(session, "assistant", {"tool_calls": [{"name": "read_news", "arguments": {}}]})
                await store.message(session, "tool", {"name": "read_news", "result": {"text": str(index) * 9000}})
            await store.message(session, "assistant", {"message": "These results have been consumed."})
        model = fixtures.ScriptedModel()
        loop = AgentLoop(store, model, build_analysis_tools(self.sessions, store),
            lambda: heartbeat(self.sessions, store.run_id, store.version))
        history, memory = await loop.trim_context(300000)
        self.assertFalse(model.calls)
        self.assertLess(token_bound([history, memory]), 64000)
        refs = [m["content"]["result"]["context_archive"] for m in history
                if m["role"] == "tool" and m["content"]["result"].get("context_archive")]
        self.assertEqual(len(refs), 5)
        page = await store.read_context(refs[0], 0, 5000)
        self.assertIn("0" * 1000, page["content"])

    async def test_model_requested_compaction_runs_after_entire_tool_batch(self):
        store = await self.active()
        registry = build_analysis_tools(self.sessions, store)
        async with store.transaction() as session:
            await store.message(session, "assistant", {"final": {"summary": "useful prior decision " * 800}})
        action = AgentAction(tool_calls=[{"name": "compact_context", "arguments": {}}, self.read().tool_calls[0]])
        await fixtures.AgentPostgresTests.save_tool_decision(self, store, action, registry)
        model = fixtures.ScriptedModel(json.dumps({"notes": "Goal and prior decisions retained."}), self.final())
        loop = AgentLoop(store, model, registry, lambda: heartbeat(self.sessions, store.run_id, store.version))
        await loop.run()
        self.assertEqual((await analysis_result(self.sessions, store.run_id)).status, "success")
        rows = await self.rows(analysis_tool_calls, store.run_id)
        self.assertEqual({row["name"] for row in rows}, {"compact_context", "read_news"})
        self.assertTrue(all(row["status"] == "success" for row in rows))
        events = [m["content"] for m in await self.rows(analysis_messages, store.run_id) if m["role"] == "event"]
        self.assertEqual(sum(e.get("trigger") == "manual" for e in events), 1)
        self.assertEqual(len(model.calls), 2)

    async def test_reactive_compaction_reduces_payload_below_threshold_and_retry_is_bounded(self):
        from tests.analysis.test_agent_retry import http_error
        store = await self.active(retry_initial_seconds=0)
        async with store.transaction() as session:
            for index in range(3):
                await store.message(session, "assistant", {"final": {"summary": str(index) * 6000}})
        registry = build_analysis_tools(self.sessions, store)
        final = AgentAction(final={"summary": "Further evidence is needed.", "limitations": ["No verified findings"]})
        model = fixtures.ScriptedModel(http_error(400, "context_length_exceeded"),
            json.dumps({"notes": "Retain decisions and outstanding questions."}), final)
        loop = AgentLoop(store, model, registry, lambda: heartbeat(self.sessions, store.run_id, store.version))
        await loop.run()
        self.assertLess(token_bound(model.calls[-1]), token_bound(model.calls[0]))
        self.assertEqual(len(model.calls), 3)
        self.assertEqual((await analysis_result(self.sessions, store.run_id)).status, "partial")
        events = [m["content"] for m in await self.rows(analysis_messages, store.run_id) if m["role"] == "event"]
        self.assertTrue(any(e.get("trigger") == "reactive" for e in events))
