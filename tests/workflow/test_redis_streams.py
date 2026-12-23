"""Redis-backed idempotency and recovery tests for the Workflow stage boundary."""
import unittest
import asyncio
from uuid import uuid4

from src.news.models import NewsItem
from src.workflow.filter import FilterOutcome
from src.workflow.redis_streams import WorkflowStreams, candidate_signature, fence_workflow_run


class WorkflowStreamsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.run_id = uuid4()
        self.version = 1
        self.streams = await WorkflowStreams.connect(self.run_id, self.version)
        await self.streams.initialize(3, {"主题 / 甲": 2, "主题 / 乙": 2}, resuming=False)

    async def asyncTearDown(self):
        await self.streams.redis.delete(*await self.streams.redis.keys(self.streams.base + "*"))
        await self.streams.close()

    @staticmethod
    def item(*, source="wire", title="芯片发布", url="https://news.example/item", tags=None):
        return NewsItem(channel="newsnow", source=source, title=title, url=url,
                        source_excerpt="芯片产业新闻", search_query="芯片",
                        search_tags=tags or ["主题 / 甲"])

    async def offer_and_read_filter(self, item):
        signature = candidate_signature(item)
        status, _ = await self.streams.offer(signature, item, index=0)
        self.assertEqual(status, "inserted")
        entries = await self.streams.read_filter("filter-test", count=1)
        self.assertEqual(len(entries), 1)
        return signature, entries[0][0]

    async def test_duplicate_signature_and_same_url_different_candidate_are_counted_once(self):
        first = self.item()
        first_signature = candidate_signature(first)
        self.assertEqual((await self.streams.offer(first_signature, first, index=0))[0], "inserted")
        self.assertEqual((await self.streams.offer(first_signature, first, index=0))[0], "already_exists")
        second = self.item(source="wire-copy", title="芯片发布更新")
        self.assertNotEqual(candidate_signature(first), candidate_signature(second))
        self.assertEqual((await self.streams.offer(candidate_signature(second), second, index=1))[0], "inserted")
        meta = await self.streams.redis.hgetall(self.streams.meta)
        self.assertEqual((int(meta["collected"]), int(meta["duplicate_urls"])), (2, 1))
        self.assertEqual((await self.streams.pending_counts())["pending_filter"], 2)

    async def test_candidate_signature_changes_when_same_article_has_new_body(self):
        first = self.item()
        changed = first.model_copy(update={"content": "同一篇文章更新后的正文"})
        self.assertEqual(first.url, changed.url)
        self.assertNotEqual(candidate_signature(first), candidate_signature(changed))

    async def test_candidate_offer_reports_failed_without_partial_hash_write(self):
        item = self.item()
        signature = candidate_signature(item)
        await self.streams.redis.set(self.streams.urls, "wrong-key-type")
        status, error = await self.streams.offer(signature, item, index=0)
        self.assertEqual(status, "failed")
        self.assertEqual(error["error_type"], "ResponseError")
        self.assertIsNone(await self.streams.candidate(signature))

    async def test_filter_quota_merge_and_store_ack_are_idempotent(self):
        identity = uuid4()
        item_a = self.item(tags=["主题 / 甲"])
        signature, message_id = await self.offer_and_read_filter(item_a)
        outcome_a = FilterOutcome(index=0, status="kept", reason="命中", tags=["主题 / 甲"])
        state, result = await self.streams.finish_filter(signature, message_id, outcome_a, identity)
        self.assertEqual((state, result["tags"]), ("pending_store", ["主题 / 甲"]))
        repeated_state, _ = await self.streams.finish_filter(signature, message_id, outcome_a, identity)
        self.assertEqual(repeated_state, "pending_store")

        item_b = self.item(source="wire-2", title="芯片发布的另一来源", tags=["主题 / 乙"])
        signature_b, message_b = await self.offer_and_read_filter(item_b)
        outcome_b = FilterOutcome(index=1, status="kept", reason="命中", tags=["主题 / 乙"])
        self.assertEqual((await self.streams.finish_filter(
            signature_b, message_b, outcome_b, identity))[0], "pending_store")
        quota = await self.streams.redis.hgetall(self.streams.quotas)
        self.assertEqual(json_list(quota[f"article:{identity}"]), {"主题 / 甲", "主题 / 乙"})
        self.assertEqual((int(quota["task"]), int(quota["tag:主题 / 甲"]),
                          int(quota["tag:主题 / 乙"])), (1, 1, 1))

        entries = await self.streams.read_store("store-test", count=2)
        self.assertEqual(len(entries), 2)
        for message_id, fields in entries:
            await self.streams.finish_store(fields["candidate"], message_id)
            await self.streams.finish_store(fields["candidate"], message_id)
        self.assertEqual(await self.streams.pending_counts(),
                         {"pending_filter": 0, "pending_store": 0})
        for current_signature in (signature, signature_b):
            self.assertEqual((await self.streams.candidate(current_signature))["state"], "stored")

    async def test_page_cursor_cas_does_not_skip_when_replayed(self):
        item = self.item()
        signature = candidate_signature(item)
        page_key = self.streams.page_key("wire", "section", "芯片", 0)
        state_key = "wire\x1fsection\x1f芯片"
        await self.streams.store_page(page_key, {"items": [item.model_dump(mode="json")]},
                                      state_key=state_key)
        await self.streams.offer(signature, item, index=0, page_id=page_key)
        await self.streams.advance_page(page_key, state_key=state_key, expected_page=0,
            keyword_index=0, keyword_count=1, cursor_key="wire\x1fsection", exhausted=False,
            signatures=[signature], polling_snapshot={"sources": {}})
        with self.assertRaisesRegex(RuntimeError, "CAS 冲突"):
            await self.streams.advance_page(page_key, state_key=state_key, expected_page=0,
                keyword_index=0, keyword_count=1, cursor_key="wire\x1fsection", exhausted=False,
                signatures=[signature], polling_snapshot={"sources": {}})
        self.assertEqual(await self.streams.redis.hget(self.streams.polling, f"round:{state_key}"), "1")

    async def test_missing_stream_entry_is_rebuilt_from_candidate_hash(self):
        item = self.item()
        signature = candidate_signature(item)
        self.assertEqual((await self.streams.offer(signature, item, index=0))[0], "inserted")
        filter_record = await self.streams.candidate(signature)
        filter_stream_id = filter_record["stream1_id"]
        await self.streams.redis.delete(self.streams.filter_stream)
        await self.streams.redis.xgroup_create(self.streams.filter_stream, "interestread_filter_v1",
                                               id="0-0", mkstream=True)
        await self.streams.repair_missing_messages()
        repaired_filter = await self.streams.candidate(signature)
        self.assertNotEqual(repaired_filter["stream1_id"], filter_stream_id)
        filter_entries = await self.streams.read_filter("filter-repair", count=1)
        message_id = filter_entries[0][0]
        outcome = FilterOutcome(index=0, status="kept", reason="命中", tags=["主题 / 甲"])
        await self.streams.finish_filter(signature, message_id, outcome, uuid4())
        record = await self.streams.candidate(signature)
        store_stream_id = record["stream2_id"]
        await self.streams.redis.delete(self.streams.store_stream)
        await self.streams.redis.xgroup_create(self.streams.store_stream, "interestread_store_v1",
                                               id="0-0", mkstream=True)
        await self.streams.repair_missing_messages()
        repaired = await self.streams.candidate(signature)
        self.assertNotEqual(repaired["stream2_id"], store_stream_id)
        entries = await self.streams.read_store("store-repair", count=1)
        self.assertEqual(entries[0][1]["candidate"], signature)

    async def test_runtime_compensation_requeues_acked_pending_but_not_valid_pel(self):
        lost = self.item(title="已误确认但未完成")
        lost_signature = candidate_signature(lost)
        await self.streams.offer(lost_signature, lost, index=0)
        first = await self.streams.read_filter("runtime-repair", count=1)
        self.assertEqual(len(first), 1)
        await self.streams.redis.xack(self.streams.filter_stream, "interestread_filter_v1", first[0][0])
        self.assertEqual(await self.streams.repair_missing_messages(limit=256), 1)
        requeued = await self.streams.read_filter("runtime-repair", count=1)
        self.assertEqual(requeued[0][1]["candidate"], lost_signature)

        active = self.item(title="仍在 PEL 中")
        active_signature = candidate_signature(active)
        await self.streams.offer(active_signature, active, index=1)
        active_entries = await self.streams.read_filter("runtime-repair", count=1)
        self.assertEqual(active_entries[0][1]["candidate"], active_signature)
        before = await self.streams.redis.xlen(self.streams.filter_stream)
        self.assertEqual(await self.streams.repair_missing_messages(limit=256), 0)
        self.assertEqual(await self.streams.redis.xlen(self.streams.filter_stream), before)

    async def test_unproven_stored_candidate_is_replayed_without_quota_or_stat_increment(self):
        item = self.item()
        signature = candidate_signature(item)
        await self.streams.offer(signature, item, index=0)
        entries = await self.streams.read_filter("unproven", count=1)
        await self.streams.finish_filter(signature, entries[0][0],
            FilterOutcome(index=0, status="kept", reason="命中", tags=["主题 / 甲"]), uuid4())
        store = await self.streams.read_store("unproven", count=1)
        await self.streams.finish_store(signature, store[0][0])
        before = await self.streams.redis.hgetall(self.streams.quotas)
        self.assertEqual((await self.streams.pending_counts())["pending_store"], 0)

        await self.streams.demote_unproven_stored(signature)
        after = await self.streams.redis.hgetall(self.streams.quotas)
        self.assertEqual((await self.streams.pending_counts())["pending_store"], 1)
        self.assertEqual((after["task"], after["tag:主题 / 甲"]),
                         (before["task"], before["tag:主题 / 甲"]))
        self.assertEqual(int((await self.streams.redis.hgetall(self.streams.meta))["collected"]), 1)

    async def test_stream_only_loss_rebuilds_both_streams_from_candidate_hash(self):
        first = self.item(title="待筛选")
        first_signature = candidate_signature(first)
        await self.streams.offer(first_signature, first, index=0)
        second = self.item(title="待入库", source="wire-2")
        second_signature = candidate_signature(second)
        await self.streams.offer(second_signature, second, index=1)
        entries = await self.streams.read_filter("stream-loss", count=2)
        store_message = await self.streams.finish_filter(second_signature, entries[1][0],
            FilterOutcome(index=1, status="kept", reason="命中", tags=["主题 / 甲"]), uuid4())
        self.assertEqual(store_message[0], "pending_store")
        await self.streams.redis.delete(self.streams.filter_stream, self.streams.store_stream)

        await self.streams.initialize(3, {"主题 / 甲": 2}, resuming=True)
        self.assertEqual(self.streams.recovery_class, "stream_only_loss")
        repaired_filter = await self.streams.read_filter("stream-loss-new", count=10)
        repaired_store = await self.streams.read_store("stream-loss-new", count=10)
        self.assertEqual({row[1]["candidate"] for row in repaired_filter}, {first_signature})
        self.assertEqual({row[1]["candidate"] for row in repaired_store}, {second_signature})

    async def test_critical_hash_loss_discards_stale_cursor_and_rebuilds_quota_from_rows(self):
        item = self.item()
        await self.streams.offer(candidate_signature(item), item, index=0)
        await self.streams.redis.hset(self.streams.polling, "state", '{"sources":{"wire":{"rounds":{"old":9}}}}')
        await self.streams.redis.delete(self.streams.candidates)

        await self.streams.initialize(3, {"主题 / 甲": 2}, resuming=True)
        self.assertEqual(self.streams.recovery_class, "critical_loss")
        self.assertIsNone(await self.streams.redis.hget(self.streams.polling, "state"))
        self.assertEqual(await self.streams.redis.hlen(self.streams.urls), 0)
        meta = await self.streams.redis.hgetall(self.streams.meta)
        self.assertEqual(meta["data_loss_risk"], "1")
        identity = str(uuid4())
        await self.streams.seed_committed({identity: ["主题 / 甲"]})
        quota = await self.streams.redis.hgetall(self.streams.quotas)
        self.assertEqual((quota["task"], quota["tag:主题 / 甲"]), ("1", "1"))

    async def test_concurrent_platform_page_updates_merge_source_snapshots(self):
        second = WorkflowStreams(self.streams.redis, self.run_id, self.version)
        setup = []
        for source, title in (("wire", "平台甲"), ("other", "平台乙")):
            item = self.item(source=source, title=title)
            signature = candidate_signature(item)
            page_key = self.streams.page_key(source, "section", title, 0)
            state_key = f"{source}\x1fsection\x1f{title}"
            await self.streams.store_page(page_key, {"items": [item.model_dump(mode="json")]},
                                          state_key=state_key)
            await self.streams.offer(signature, item, index=len(setup), page_id=page_key)
            setup.append((source, signature, page_key, state_key))
        snapshots = [
            {"sources": {source: {"cursor": {"section": index}, "rounds": {}}}}
            for index, (source, *_rest) in enumerate(setup)
        ]
        async def advance(owner, row, snapshot):
            source, signature, page_key, state_key = row
            await owner.advance_page(page_key, state_key=state_key, expected_page=0,
                keyword_index=0, keyword_count=1, cursor_key=f"{source}\x1fsection",
                exhausted=False, signatures=[signature], polling_snapshot=snapshot, source_id=source)
        await asyncio.gather(advance(self.streams, setup[0], snapshots[0]),
                             advance(second, setup[1], snapshots[1]))
        state = await self.streams.polling_state()
        self.assertEqual(set(state["sources"]), {"wire", "other"})

    async def test_old_execution_version_cannot_write_after_pause_fence(self):
        await fence_workflow_run(self.run_id, 2, status="paused")
        with self.assertRaisesRegex(RuntimeError, "execution_version"):
            await self.streams.offer(candidate_signature(self.item()), self.item(), index=0)

    async def test_completion_barrier_rejects_work_and_closes_candidate_admission(self):
        item = self.item()
        signature = candidate_signature(item)
        await self.streams.offer(signature, item, index=0)
        with self.assertRaisesRegex(RuntimeError, "条件"):
            await self.streams.begin_finalize()
        entries = await self.streams.read_filter("finalize-test", count=1)
        await self.streams.finish_filter(signature, entries[0][0],
            FilterOutcome(index=0, status="excluded", reason="不符合"), uuid4())
        await self.streams.begin_finalize()
        with self.assertRaisesRegex(RuntimeError, "完成判定"):
            await self.streams.offer(candidate_signature(self.item(title="迟到候选")),
                                     self.item(title="迟到候选"), index=1)


def json_list(raw):
    import json
    return set(json.loads(raw))


if __name__ == "__main__":
    unittest.main()
