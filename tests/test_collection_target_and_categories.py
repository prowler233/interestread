"""验证收录上限、任务关联、分类重复展示及恢复错误进度。"""
from unittest.mock import patch
from uuid import uuid4
from sqlalchemy import func, insert, select

from src.db.database import now
from src.db.failures import ProcessingError, save_run_failure
from src.db.tables import collection_observations, news_items, processing_errors, processing_runs
from src.service.run_service import begin_run, get_run_record, resume_run, workflow_progress
from test_local_collection_streaming import LocalStreamingFixture
from semantic_stubs import KeywordSemanticReranker


def topic(name, word):
    return {"topics": [{"id": str(uuid4()), "title": name,
            "sections": [{"id": str(uuid4()), "title": "动态", "keywords": [word]}]}]}


class CollectionTargetAndCategoryTests(LocalStreamingFixture):
    async def create_target(self, keyword, target=50, sources=("wire", "other")):
        reply = await self.client.post("/api/runs", headers=self.web_headers,
            json={"task_type": "workflow", "source_ids": list(sources), "keyword": keyword, "max_items": target})
        self.assertEqual(reply.status_code, 202, reply.text)
        from uuid import UUID
        return UUID(reply.json()["run_id"])

    async def test_rejected_candidates_do_not_consume_kept_target(self):
        self.crawl.RAJ.concurrency = 1
        self.crawl.concurrency = 1
        run = await self.create_target({"include": ["KEEP"]}, target=2)
        async def feed(descriptor):
            if descriptor["source"]["id"] == "wire":
                return [{"title": "无关候选", "url": f"https://example.org/reject/{i}"} for i in range(50)]
            return [{"title": f"KEEP 资讯 {i}", "url": f"https://example.org/keep/{i}"} for i in range(3)]
        await self.execute_with_device(run, feed)
        record = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(record["status"], "success", record["summary"])
        self.assertEqual(record["summary"]["filter"]["kept"], 2)
        self.assertEqual(record["summary"]["target_shortfall"], 0)
        self.assertEqual({job["source"]["id"] for job in self.http_jobs}, {"wire", "other"})
        async with self.sessions() as session:
            self.assertEqual(await session.scalar(select(func.count()).select_from(news_items)), 2)

    async def test_live_progress_explains_zero_kept_before_collection_finishes(self):
        import asyncio
        run = await self.create_target({"include": ["KEEP"]}, sources=("wire", "other"))
        release = asyncio.Event()
        async def feed(descriptor):
            if descriptor["source"]["id"] == "other":
                await release.wait()
                return []
            return [{"title": "Weather", "url": f"https://example.org/rejected/{i}"}
                    for i in range(20)]
        task = asyncio.create_task(self.execute_with_device(run, feed))
        try:
            async def filtered():
                active = (await workflow_progress(self.sessions, self.owner))["active"].get(str(run), {})
                return active.get("filtered", 0) >= 20
            await self.wait_for(filtered)
            current = (await workflow_progress(self.sessions, self.owner))["active"][str(run)]
            self.assertEqual(current["kept"], 0)
            self.assertEqual(current["not_kept_reasons"], {"语义相似度不足": 20})
        finally:
            release.set()
            await task

    async def test_source_exhaustion_explains_shortfall(self):
        run = await self.create_target({"include": ["KEEP"]}, target=50, sources=("wire",))
        async def feed(descriptor):
            return [{"title": "天气", "url": "https://example.org/weather"}]
        await self.execute_with_device(run, feed)
        record = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(record["summary"]["filter"]["kept"], 0)
        self.assertEqual(record["summary"]["target_shortfall"], 50)
        self.assertEqual(record["summary"]["completion_reason"], "sources_exhausted")

    async def test_pipeline_inflight_metric_pauses_at_high_watermark(self):
        import asyncio
        from unittest.mock import patch
        from src.news import filter as filter_module
        self.crawl.concurrency = 2
        self.crawl.RAJ.concurrency = 2
        run = await self.create_target({"include": ["KEEP"]}, target=2, sources=("wire", "other"))
        entered, release = asyncio.Event(), asyncio.Event()
        original = filter_module.filter_items
        calls = 0
        async def slow_filter(items, settings, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                entered.set()
                await release.wait()
            return await original(items, settings, **kwargs)
        async def feed(descriptor):
            source_id = descriptor["source"]["id"]
            return [{"title": f"KEEP 资讯 {source_id} {i}", "source_excerpt": "摘要",
                     "url": f"https://example.org/keep/{source_id}/{i}"} for i in range(10)]
        with patch.object(filter_module, "filter_items", slow_filter), \
             patch("src.service.workflow.pipeline.HybridReranker.create",
                   side_effect=KeywordSemanticReranker):
            task = asyncio.create_task(self.execute_with_device(run, feed))
            try:
                await asyncio.wait_for(entered.wait(), 5)
                async def paused():
                    active = (await workflow_progress(self.sessions, self.owner))["active"].get(str(run), {})
                    return active.get("inflight_paused") is True
                await self.wait_for(paused, timeout=6)
                current = (await workflow_progress(self.sessions, self.owner))["active"][str(run)]
                self.assertEqual((current["inflight_high"], current["inflight_low"]), (6, 3))
                self.assertEqual(current["inflight"], 6)
                self.assertEqual(sum(current["inflight_stages"].values()), current["inflight"])
                self.assertEqual(current["inflight_stages"]["parsing"] +
                                 current["inflight_stages"]["waiting_parse"], 6)
                self.assertNotIn("window_limit", current)
            finally:
                release.set()
                await task
        record = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(record["status"], "success", record["summary"])
        self.assertEqual(record["summary"]["filter"]["kept"], 2)
        self.assertEqual(record["summary"]["inflight_high"], 6)
        self.assertEqual(record["summary"]["inflight_low"], 3)
        self.assertEqual(record["summary"]["target_shortfall"], 0)

    async def test_one_news_record_shows_all_categories_and_tasks(self):
        async def feed(descriptor):
            return [{"title": "Agent GPU 公告", "url": "https://example.org/shared"}]
        with patch("src.service.workflow.pipeline.HybridReranker.create",
                   side_effect=KeywordSemanticReranker):
            first = await self.create_target(topic("智能体", "agent"), sources=("wire",))
            await self.execute_with_device(first, feed)
            second = await self.create_target(topic("硬件", "gpu"), sources=("wire",))
            await self.execute_with_device(second, feed)
        async with self.sessions() as session:
            rows = (await session.execute(select(news_items))).mappings().all()
            self.assertEqual(len(rows), 1)
            self.assertEqual(set(rows[0]["tags"]), {"智能体 / 动态", "硬件 / 动态"})
            self.assertEqual(await session.scalar(select(func.count()).select_from(collection_observations)), 2)
        result = await self.client.get("/api/news?group_by_category=true", headers=self.web_headers)
        self.assertEqual(result.status_code, 200, result.text)
        data = result.json()
        self.assertEqual((data["unique_total"], data["total"]), (1, 2))
        self.assertEqual(len({entry["id"] for entry in data["items"]}), 1)
        self.assertEqual({entry["category"] for entry in data["items"]}, {"智能体 / 动态", "硬件 / 动态"})
        self.assertEqual({task["run_id"] for task in data["items"][0]["tasks"]}, {str(first), str(second)})
        filtered = await self.client.get(f"/api/news?group_by_category=true&run_id={first}", headers=self.web_headers)
        self.assertEqual(filtered.status_code, 200, filtered.text)
        self.assertEqual(filtered.json()["total"], 1)
        self.assertEqual(filtered.json()["items"][0]["category"], "智能体 / 动态")

    async def test_resumed_task_keeps_error_history_and_progress_counts_new_errors(self):
        uid, stamp = uuid4(), now()
        snapshot = {"execution": {"task_type": "workflow", "resolved_mode": "workflow"}, "max_items": 50}
        async with self.sessions.begin() as session:
            await session.execute(insert(processing_runs).values(id=uid, owner_id=self.owner, status="failed",
                execution_version=1, started_at=stamp, finished_at=stamp, lease_expires_at=stamp,
                config_snapshot=snapshot, summary={}))
            await session.execute(insert(processing_errors).values(run_id=uid, occurred_at=stamp,
                stage="filter", error_type="TypeError", reason="恢复前错误"))
        self.assertEqual(await resume_run(self.sessions, uid, owner_id=self.owner, limits=self.settings), "queued")
        first = (await workflow_progress(self.sessions, self.owner))["active"][str(uid)]
        self.assertEqual(first["error_count"], 1)
        self.assertEqual(first["processing_error_count"], 1)
        self.assertEqual(first["failed_source_count"], 0)
        self.assertEqual(first["filter_excluded_count"], 0)
        self.assertEqual(first["target"], 50)
        version, _ = await begin_run(self.sessions, uid, snapshot)
        await save_run_failure(self.sessions, uid, version, ProcessingError(stage="fetch", error_type="SourceError", reason="来源失败"))
        progress = await workflow_progress(self.sessions, self.owner)
        self.assertEqual(progress["active"][str(uid)]["error_count"], 2)
        # 整源失败属于来源失败明细，不计入处理异常；历史错误记录总表仍保留 2 条。
        self.assertEqual(progress["active"][str(uid)]["processing_error_count"], 1)
        await save_run_failure(self.sessions, uid, version, ProcessingError(stage="filter", error_type="TypeError", reason="筛选失败"))
        progress = await workflow_progress(self.sessions, self.owner)
        self.assertEqual(progress["active"][str(uid)]["error_count"], 3)
        self.assertEqual(progress["active"][str(uid)]["processing_error_count"], 2)

    async def test_duplicate_candidate_uses_one_queue_slot_and_one_scan_slot(self):
        from unittest.mock import patch
        from src.news import filter as filter_module

        run = await self.create_target({"include": ["KEEP"]}, target=2, sources=("wire",))
        original = filter_module.filter_items
        screened = []

        async def filter_once(items, settings, **kwargs):
            screened.extend(item.title for item in items)
            return await original(items, settings, **kwargs)

        async def feed(descriptor):
            repeated = [
                {"title": "KEEP 航天运载器升空", "url": f"https://example.org/one?utm_source={i}"}
                for i in range(6)
            ]
            return repeated + [{"title": "KEEP 临床试验报告发布", "url": "https://example.org/two"}]

        with patch.object(filter_module, "filter_items", filter_once), \
             patch("src.service.workflow.pipeline.HybridReranker.create",
                   side_effect=KeywordSemanticReranker):
            await self.execute_with_device(run, feed)
        record = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(record["summary"]["queued_candidates"], 2)
        self.assertEqual(record["summary"]["duplicate_urls_before_queue"], 5)
        self.assertEqual(record["summary"]["filter"]["kept"], 2)
        self.assertCountEqual(screened, ["KEEP 航天运载器升空", "KEEP 临床试验报告发布"])

    async def test_duplicate_url_counts_once_and_merges_category_tags(self):
        config = topic("综合", "agent")
        config["topics"][0]["sections"].append({"id": str(uuid4()), "title": "硬件", "keywords": ["gpu"]})
        run = await self.create_target(config, target=2)
        async def feed(descriptor):
            return [{"title": "Agent 公告" if descriptor["source"]["id"] == "wire" else "GPU 公告",
                     "url": "https://example.org/shared-in-run"}]
        with patch("src.service.workflow.pipeline.HybridReranker.create",
                   side_effect=KeywordSemanticReranker):
            await self.execute_with_device(run, feed)
        record = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(record["summary"]["filter"]["kept"], 1)
        self.assertEqual(record["summary"]["target_shortfall"], 1)
        self.assertEqual(record["summary"]["queued_candidates"], 1)
        self.assertEqual(record["summary"]["duplicate_urls_before_queue"], 1)
        async with self.sessions() as session:
            row = (await session.execute(select(news_items))).mappings().one()
            self.assertEqual(set(row["tags"]), {"综合 / 动态", "综合 / 硬件"})
            observation = (await session.execute(select(collection_observations))).mappings().one()
            self.assertEqual(set(observation["tags"]), {"综合 / 动态", "综合 / 硬件"})
