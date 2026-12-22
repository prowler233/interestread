"""真实 PostgreSQL/Redis 验证事件连续追问、预算继承与并发提交。"""
import asyncio
import json
import unittest
from unittest.mock import patch
from uuid import NAMESPACE_URL, uuid4, uuid5

from sqlalchemy import select, update

from src.analysis.agent.context import compression_batches, merge_memory, prune_context, token_bound
from src.analysis.agent.models import AgentLimit
from src.analysis.agent.loop import AgentLoop
from src.contracts.schemas import FollowupCreate
from src.analysis.checkpoint import AgentCheckpoint, CheckpointUnavailable
from src.analysis.store import AnalysisStore
from src.db.database import ExecutionLost
from src.db.tables import analysis_sessions, processing_runs
from src.analysis.conversation import FollowupConflict, ask_followup
from src.analysis.service import analysis_progress, analysis_result, execute_analysis
from src.tasks.runs import RunNotFound, require_run
from src.tasks.runs import begin_run, heartbeat, submit_run
from src.analysis.tools.news_tools import NewsTools
import tests.analysis.test_agent_loop as fixtures


class ConversationTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.AgentPostgresTests.asyncSetUp
    snapshot = fixtures.AgentPostgresTests.snapshot
    final = fixtures.AgentPostgresTests.final
    read = fixtures.AgentPostgresTests.read
    rows = fixtures.AgentPostgresTests.rows
    http = fixtures.AgentPostgresTests.http

    async def asyncTearDown(self):
        async with self.sessions() as session:
            ids = (await session.execute(select(processing_runs.c.id))).scalars().all()
        for run_id in ids:
            await AgentCheckpoint(uuid5(NAMESPACE_URL, f"{run_id}:analysis")).clear()
        await fixtures.AgentPostgresTests.asyncTearDown(self)

    async def parent(self, **limits):
        from src.tasks.runs import submit_run
        snapshot = self.snapshot(**limits)
        snapshot["analysis"]["checkpoint_protocol"] = "redis_v1"
        snapshot["analysis"]["context_protocol"] = "threshold_v2"
        run_id = await submit_run(self.sessions, snapshot)
        await execute_analysis(self.sessions, run_id, snapshot, client=fixtures.ScriptedModel(self.read(), self.final()))
        state = next(s for s in await self.rows(analysis_sessions) if s["run_id"] == run_id)
        self.addAsyncCleanup(AgentCheckpoint(state["id"]).clear)
        return run_id, snapshot

    async def test_followup_preserves_report_evidence_dialogue_and_total_usage(self):
        parent, snapshot = await self.parent(recursion_limit=4)
        original = await analysis_result(self.sessions, parent)
        body = FollowupCreate(question="What caused the recall?", request_id=uuid4())
        child = await ask_followup(self.sessions, parent, body)
        self.assertEqual(await ask_followup(self.sessions, parent, body), child)
        row = await require_run(self.sessions, child)
        self.assertEqual(row["status"], "queued")
        model = fixtures.ScriptedModel(self.final())
        await execute_analysis(self.sessions, child, row["config_snapshot"], client=model)
        self.assertEqual(model.calls[0]["question"], body.question)
        questions = [m["content"].get("question") for m in model.calls[0]["messages"] if m["role"] == "user"]
        self.assertEqual(questions, [snapshot["analysis"]["question"], body.question])
        result = await analysis_result(self.sessions, child)
        self.assertEqual(result.analysis, original.analysis)
        self.assertEqual(result.usage["budget_tokens"], original.usage["budget_tokens"] + 150)
        self.assertEqual(result.usage["model_calls"], 3)
        self.assertEqual((await analysis_result(self.sessions, parent)).analysis, original.analysis)
        progress = await analysis_progress(self.sessions, parent, owner_id=None, limit=10, offset=0)
        self.assertEqual(progress["conversation"]["next_run_id"], str(child))
        self.assertFalse(progress["conversation"]["can_followup"])
        child_state = next(s for s in await self.rows(analysis_sessions) if s["run_id"] == child)
        self.addAsyncCleanup(AgentCheckpoint(child_state["id"]).clear)

    async def test_phased_agent_continues_through_planning_review_and_synthesis(self):
        from config.agent_settings import AgentSettings
        import tests.analysis.test_agent_planning as planning
        snapshot = self.snapshot(token_budget=1000000, trim_threshold_tokens=100000)
        common, prompts = AgentSettings(_env_file=None).read_prompts()
        snapshot["analysis"].update(architecture="plan_execute", phase_protocol="bounded_v1",
            checkpoint_protocol="redis_v1", context_protocol="threshold_v2", prompt=common, phase_prompts=prompts)
        def responses():
            review = planning.PlanningPostgresTests.review(self).model_dump(exclude_defaults=True, mode="json")
            review["assessments"] = [{"finding_index": 0, "supported": True, "explanation": "原文支持该发现"}]
            final = {"final": {"summary": "Nova recalled model X.", "finding_indices": [0],
                              "limitations": [], "visualizations": []}}
            actions = [planning.proposal(planning.spec("a")), self.read(),
                       planning.PlanningPostgresTests.result(self)]
            return [*(a.model_dump_json(exclude_defaults=True) for a in actions), json.dumps(review), json.dumps(final)]
        parent = await submit_run(self.sessions, snapshot)
        parent_model = fixtures.ScriptedModel(*responses())
        await execute_analysis(self.sessions, parent, snapshot, client=parent_model)
        parent_result = await analysis_result(self.sessions, parent)
        self.assertEqual(parent_result.status, "success", (parent_result.termination_reason,
            [call.get("orchestration", {}).get("phase", "compaction") for call in parent_model.calls]))
        child = await ask_followup(self.sessions, parent, FollowupCreate(question="Why?", request_id=uuid4()))
        row = await require_run(self.sessions, child)
        model = fixtures.ScriptedModel(*responses())
        await execute_analysis(self.sessions, child, row["config_snapshot"], client=model)
        result = await analysis_result(self.sessions, child)
        self.assertEqual(result.status, "success")
        self.assertEqual(result.usage["model_calls"], 10)
        self.assertEqual([call["orchestration"]["phase"] for call in model.calls],
                         ["planning", "executing", "executing", "reflecting", "synthesis"])
        self.assertEqual(model.calls[0]["conversation"]["parent_run_id"], str(parent))
        checkpoint = await AgentCheckpoint(result.analysis_session_id).load()
        self.assertEqual(checkpoint["state"]["status"], "success")

    async def test_parallel_questions_have_one_successor_and_ownership_is_checked(self):
        parent, _ = await self.parent()
        bodies = [FollowupCreate(question=q, request_id=uuid4()) for q in ("Why?", "When?")]
        replies = await asyncio.gather(*(ask_followup(self.sessions, parent, body) for body in bodies), return_exceptions=True)
        self.assertEqual(sum(isinstance(r, FollowupConflict) for r in replies), 1)
        with self.assertRaises(RunNotFound):
            await ask_followup(self.sessions, parent, bodies[0], owner_id=uuid4())

    async def test_dialogue_endpoint_returns_ordered_questions_answers_and_checks_owner(self):
        from src.analysis.service import analysis_dialogue
        parent, _ = await self.parent()
        child = await ask_followup(self.sessions, parent, FollowupCreate(question="Why was it recalled?", request_id=uuid4()))
        row = await require_run(self.sessions, child)
        await execute_analysis(self.sessions, child, row["config_snapshot"], client=fixtures.ScriptedModel(self.final()))
        async with self.http() as client:
            response = await client.get(f"/api/runs/{child}/analysis/dialogue")
            self.assertEqual(response.status_code, 200, response.text)
            page = response.json()
            self.assertEqual(page["total"], 2)
            self.assertEqual([item["run_id"] for item in page["items"]], [str(parent), str(child)])
            self.assertEqual(page["items"][1]["question"], "Why was it recalled?")
            self.assertEqual(page["items"][1]["answer"], self.final().final.summary)
            self.assertNotIn("tool_calls", page["items"][0])
            older = await client.get(f"/api/runs/{child}/analysis/dialogue?limit=1&offset=1")
            self.assertEqual(older.json()["items"][0]["run_id"], str(parent))
        with self.assertRaises(RunNotFound):
            await analysis_dialogue(self.sessions, child, owner_id=uuid4())

    async def test_followup_has_no_question_or_cumulative_call_limit_and_keeps_per_answer_guard(self):
        parent, _ = await self.parent(recursion_limit=2)
        state = next(s for s in await self.rows(analysis_sessions) if s["run_id"] == parent)
        async with self.sessions.begin() as session:
            row = (await session.execute(select(processing_runs).where(processing_runs.c.id == parent))).mappings().one()
            snapshot = row["config_snapshot"]
            snapshot["analysis"]["conversation"] = {"question_index": 10, "root_run_id": str(parent)}
            await session.execute(update(processing_runs).where(processing_runs.c.id == parent).values(config_snapshot=snapshot))
            await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == parent).values(
                usage={**state["usage"], "model_calls": 48}))
        child = await ask_followup(self.sessions, parent, FollowupCreate(question="Question eleven", request_id=uuid4()))
        row = await require_run(self.sessions, child)
        await execute_analysis(self.sessions, child, row["config_snapshot"], client=fixtures.ScriptedModel(self.final()))
        result = await analysis_result(self.sessions, child)
        self.assertEqual(result.status, "success")
        self.assertEqual(result.usage["model_calls"], 49)
        self.assertEqual(result.usage["answer_model_calls"], 1)
        self.assertEqual(result.usage["budget_tokens"], state["usage"]["budget_tokens"] + 150)
        progress = await analysis_progress(self.sessions, child, owner_id=None, limit=10, offset=0)
        self.assertEqual(progress["conversation"]["question_index"], 11)
        self.assertTrue(progress["conversation"]["can_followup"])
        store = AnalysisStore(self.sessions, parent, 1, self.snapshot(recursion_limit=2)["analysis"])
        # 单次回答的防死循环保护仍然生效；它不限制整个事件的追问额度。
        async with self.sessions.begin() as session:
            await session.execute(update(processing_runs).where(processing_runs.c.id == parent).values(status="running"))
        with self.assertRaisesRegex(AgentLimit, "recursion_limit"):
            await store.reserve_model(uuid4(), "fixture", {}, 1, 0)
        self.assertEqual(state["usage"]["model_calls"], 2)

    async def test_cumulative_usage_over_64k_allows_followup_and_redis_failure_is_atomic(self):
        other, _ = await self.parent()
        body = FollowupCreate(question="Why?", request_id=uuid4())
        with patch.object(AgentCheckpoint, "load", side_effect=OSError("offline")):
            async with self.http() as client:
                response = await client.post(f"/api/runs/{other}/analysis/questions", json=body.model_dump(mode="json"))
                self.assertEqual(response.status_code, 503, response.text)
        async with self.sessions.begin() as session:
            state = (await session.execute(select(analysis_sessions).where(analysis_sessions.c.run_id == other))).mappings().one()
            await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == other).values(
                usage={**state["usage"], "budget_tokens": 64000}))
        child = await ask_followup(self.sessions, other, body)
        row = await require_run(self.sessions, child)
        model = fixtures.ScriptedModel(self.final())
        await execute_analysis(self.sessions, child, row["config_snapshot"], client=model)
        result = await analysis_result(self.sessions, child)
        self.assertEqual(result.status, "success")
        self.assertEqual(result.usage["budget_tokens"], 64150)
        self.assertEqual(result.usage["answer_budget_tokens"], 150)
        progress = await analysis_progress(self.sessions, child, owner_id=None, limit=10, offset=0)
        self.assertTrue(progress["conversation"]["can_followup"])
        self.assertNotIn("token_limit", progress["conversation"])
        self.assertEqual(progress["conversation"]["compression_threshold"], 64000)

    async def test_checkpoint_fences_old_workers_and_restores_context_after_cache_loss(self):
        checkpoint = AgentCheckpoint(uuid4())
        self.addAsyncCleanup(checkpoint.clear)
        await checkpoint.save(2, {"history": [], "memory": {}, "cursor": 0}, 30)
        with self.assertRaises(ExecutionLost):
            await checkpoint.save(1, {"history": [{"role": "user", "content": {"question": "stale"}}],
                                      "memory": {}, "cursor": 0}, 30)
        self.assertEqual((await checkpoint.load())["history"], [])
        parent, snapshot = await self.parent()
        store = AnalysisStore(self.sessions, parent, 1, snapshot["analysis"])
        before, _, _ = await store.context_history()
        await store.checkpoint.clear()
        after, _, _ = await store.context_history()
        self.assertEqual(before, after)

    async def test_missing_redis_seed_rebuilds_durable_dialogue_without_resetting_usage(self):
        parent, _ = await self.parent()
        child = await ask_followup(self.sessions, parent, FollowupCreate(question="Why?", request_id=uuid4()))
        await AgentCheckpoint(uuid5(NAMESPACE_URL, f"{child}:analysis")).clear()
        row = await require_run(self.sessions, child)
        model = fixtures.ScriptedModel(self.final())
        await execute_analysis(self.sessions, child, row["config_snapshot"], client=model)
        self.assertEqual((await analysis_result(self.sessions, child)).usage["budget_tokens"], 450)
        self.assertEqual([m["content"].get("question") for m in model.calls[0]["messages"] if m["role"] == "user"],
                         ["What happened to Nova?", "Why?"])
        self.assertEqual((await analysis_result(self.sessions, parent)).usage["model_calls"], 2)

    async def test_checkpoint_outage_stops_before_any_model_request_and_remains_resumable(self):
        from src.tasks.runs import resume_run
        snapshot = self.snapshot()
        snapshot["analysis"]["checkpoint_protocol"] = "redis_v1"
        run_id = await submit_run(self.sessions, snapshot)
        model = fixtures.ScriptedModel(self.read(), self.final())
        with patch.object(AgentCheckpoint, "save", side_effect=CheckpointUnavailable("offline")):
            await execute_analysis(self.sessions, run_id, snapshot, client=model)
        self.assertFalse(model.calls)
        result = await analysis_result(self.sessions, run_id)
        self.assertEqual(result.termination_reason, "checkpoint_unavailable")
        self.assertEqual(await resume_run(self.sessions, run_id), "queued")
        await execute_analysis(self.sessions, run_id, snapshot, client=model)
        result = await analysis_result(self.sessions, run_id)
        self.assertEqual(result.status, "success")
        self.assertEqual(result.usage["model_calls"], 2)

    async def test_64k_context_is_compressed_and_agent_continues_without_erasing_usage(self):
        from src.analysis.agent.models import AgentAction
        snapshot = self.snapshot()
        snapshot["analysis"].update(checkpoint_protocol="redis_v1", context_protocol="threshold_v2")
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        store = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
        await store.open()
        async with store.transaction() as session:
            state = await store.state(session)
            await session.execute(update(analysis_sessions).where(analysis_sessions.c.run_id == run_id).values(
                usage={**state["usage"], "budget_tokens": 70000}))
            for index in range(3):
                await store.message(session, "assistant", {"final": {"summary": f"segment-{index}: " + "a" * 29000}})
        digest = json.dumps({"notes": "Read all three segments; preserve the outstanding question."})
        final = AgentAction(final={"summary": "Further verification is needed.", "limitations": ["Unverified source"]})
        model = fixtures.ScriptedModel(digest, digest, digest, final)
        loop = AgentLoop(store, model, NewsTools(self.sessions), lambda: heartbeat(self.sessions, run_id, version))
        history, memory = await loop.trim_context(300000)
        self.assertEqual(len(model.calls), 3)
        self.assertLess(token_bound([history, memory]), 64000)
        for index, call in enumerate(model.calls):
            self.assertIn(f"segment-{index}", json.dumps(call["messages"]))
        await loop.run()
        result = await analysis_result(self.sessions, run_id)
        self.assertEqual(result.status, "partial")
        self.assertEqual(result.usage["budget_tokens"], 70600)
        self.assertEqual(result.usage["answer_budget_tokens"], 600)
        self.assertEqual(len(model.calls), 4)
        checkpoint = await store.checkpoint.load()
        self.assertEqual(checkpoint["state"]["status"], "partial")
        self.assertLess(checkpoint["context_stats"]["tokens_upper_bound"], 64000)

    async def test_old_64k_budget_snapshot_migrates_when_user_follows_up(self):
        parent, _ = await self.parent(token_budget=64000)
        async with self.sessions.begin() as session:
            row = (await session.execute(select(processing_runs).where(processing_runs.c.id == parent))).mappings().one()
            snapshot = row["config_snapshot"]
            snapshot["analysis"].pop("context_protocol", None)
            await session.execute(update(processing_runs).where(processing_runs.c.id == parent).values(config_snapshot=snapshot))
        child = await ask_followup(self.sessions, parent, FollowupCreate(question="Continue", request_id=uuid4()))
        row = await require_run(self.sessions, child)
        self.assertIsNone(row["config_snapshot"]["analysis"]["limits"]["token_budget"])
        self.assertEqual(row["config_snapshot"]["analysis"]["limits"]["trim_threshold_tokens"], 64000)

    async def test_compaction_is_bounded_metered_and_keeps_evidence_verbatim(self):
        snapshot = self.snapshot(token_budget=1000000, trim_threshold_tokens=12000)
        snapshot["analysis"]["checkpoint_protocol"] = "redis_v1"
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        store = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
        await store.open()
        for i in range(3):
            async with store.transaction() as session:
                await store.message(session, "tool", {"name": "read_news", "result": {"items": [{
                    "news_item_id": str(self.news_id), "url": str(self.news.url), "title": self.news.title,
                    "content": self.news.content + str(i) + " evidence" * 600}]}})
        digest = json.dumps({"notes": "Previously investigated recall; verify the underlying cause."})
        model = fixtures.ScriptedModel(digest)
        loop = AgentLoop(store, model, NewsTools(self.sessions), lambda: heartbeat(self.sessions, run_id, version))
        history, memory = await loop.trim_context(9000)
        self.assertEqual(len(model.calls), 1)
        self.assertIn("notes", memory)
        self.assertTrue(any(self.news.content in entry["quote"] for entry in memory["source_excerpts"]))
        self.assertLessEqual(token_bound([history, memory]), 12000)
        self.assertEqual((await store.state())["usage"]["model_calls"], 1)
        self.assertEqual((await store.state())["usage"]["budget_tokens"], 150)
        # 相同上下文已保存到 Redis，不会在恢复/重建请求时重复压缩付费。
        await loop.trim_context(9000)
        self.assertEqual(len(model.calls), 1)

    async def test_compaction_failure_has_one_attempt_and_conservatively_charges_budget(self):
        snapshot = self.snapshot(token_budget=1000000)
        run_id = await submit_run(self.sessions, snapshot)
        version, _ = await begin_run(self.sessions, run_id, snapshot)
        store = AnalysisStore(self.sessions, run_id, version, snapshot["analysis"])
        await store.open()
        model = fixtures.ScriptedModel(TimeoutError("offline"))
        loop = AgentLoop(store, model, NewsTools(self.sessions), lambda: heartbeat(self.sessions, run_id, version))
        notes = await loop.compress_context([{"role": "user", "content": {"question": "Long but useful context"}}], {}, 3000)
        self.assertIsNone(notes)
        state = await store.state()
        self.assertEqual(len(model.calls), 1)
        self.assertEqual(state["usage"]["model_calls"], 1)
        self.assertEqual(state["usage"]["unknown_calls"], 1)
        self.assertGreater(state["usage"]["budget_tokens"], 0)
        await loop.compress_context([{"role": "user", "content": {"question": "Long but useful context"}}], {}, 3000)
        self.assertEqual(len(model.calls), 1)


    async def test_selected_news_reaches_model_and_dialogue_without_changing_question(self):
        from src.analysis.service import analysis_dialogue
        parent, _ = await self.parent()
        body = FollowupCreate(question="请核实这个事件", request_id=uuid4(), selected_news_ids=[self.news_id])
        child = await ask_followup(self.sessions, parent, body)
        self.assertEqual(await ask_followup(self.sessions, parent, body), child)
        row = await require_run(self.sessions, child)
        model = fixtures.ScriptedModel(self.read(), self.final())
        await execute_analysis(self.sessions, child, row["config_snapshot"], client=model)
        self.assertEqual(model.calls[0]["question"], body.question)
        self.assertEqual(model.calls[0]["selected_news"], [{"news_item_id": str(self.news_id), "title": self.news.title}])
        self.assertIn("selected_news", model.system_prompts[0])
        page = await analysis_dialogue(self.sessions, child, owner_id=None)
        self.assertEqual(page["items"][-1]["question"], body.question)
        self.assertEqual(page["items"][-1]["selected_news"][0]["title"], self.news.title)
        with self.assertRaises(FollowupConflict):
            await ask_followup(self.sessions, parent, body.model_copy(update={"selected_news_ids": []}))


class ContextPruningTests(unittest.TestCase):
    def test_long_multibyte_message_is_split_into_bounded_complete_fragments(self):
        content = {"question": "中文上下文与引用：\"test\"。" * 1000}
        messages = [{"role": "user", "content": content}]
        batches = list(compression_batches(messages, 2000))
        self.assertGreater(len(batches), 1)
        self.assertTrue(all(token_bound(batch) <= 2000 for batch in batches))
        reconstructed = "".join(part["content"]["fragment"] for batch in batches for part in batch)
        self.assertEqual(json.loads(reconstructed), content)

    def test_dedup_and_scoring_preserve_question_and_verbatim_source(self):
        question = {"role": "user", "content": {"question": "Nova recall"}}
        evidence = {"role": "tool", "content": {"name": "read_news", "result": {"items": [{
            "news_item_id": str(uuid4()), "url": "https://example.org", "title": "Nova recall",
            "content": "Original evidence"}]}}}
        junk = {"role": "tool", "content": {"name": "search", "result": {"items": []}}}
        history = [question, evidence, *([junk] * 40)]
        recent, summary, _ = prune_context(history, 3000, "Nova recall")
        self.assertIn(question, recent)
        self.assertIn(evidence, recent)
        self.assertEqual(recent.count(junk), 1)
        memory = merge_memory({}, json.loads(summary) if summary else {}, 1000)
        self.assertLessEqual(len(json.dumps([recent, memory], ensure_ascii=False)), 3000)
        self.assertGreater(token_bound("中文"), len("中文"))
