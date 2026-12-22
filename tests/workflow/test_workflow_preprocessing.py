"""Workflow pre-processing: basic filter, keyword relevance scoring and exact URL index."""
import unittest
from unittest.mock import patch
from uuid import UUID, uuid4

from sqlalchemy import select

from config.filter_settings import FilterSettings
from config.snapshot_settings import restore_settings, snapshot_settings
from src.db.tables import news_items
from src.workflow.filter import filter_items
from src.news.models import NewsItem
from src.workflow.preprocess import basic_filter_reason
from src.tasks.runs import get_run_record
from tests.workflow.test_local_collection_streaming import LocalStreamingFixture


def news(title="独立游戏新作公布", url="https://example.org/a", description="", **updates):
    return NewsItem(channel="feed", source="wire", title=title, url=url,
                    source_excerpt=description, **updates)


class PreprocessUnitTests(unittest.IsolatedAsyncioTestCase):
    def test_basic_filter_rejects_noise_but_keeps_empty_description(self):
        self.assertEqual(basic_filter_reason(news(title="   ")), "标题为空")
        self.assertEqual(basic_filter_reason(news(title="!!! ???")), "标题无有效文字")
        self.assertEqual(basic_filter_reason(news(title="独立游戏锟斤拷资讯")), "疑似乱码")
        self.assertEqual(basic_filter_reason(news(title="独立游戏加微信免费领取")), "明显垃圾资讯")
        self.assertIsNone(basic_filter_reason(news(title="独立游戏新作公布", description="")))

    async def test_unfiltered_task_does_not_apply_topic_relevance(self):
        settings = FilterSettings(keyword={"include": [], "exclude": []})
        outcomes = await filter_items([news(title="普通天气预报", url="https://example.org/weather")], settings)
        self.assertEqual(outcomes[0].status, "kept")
        self.assertEqual(outcomes[0].tags, ["未分类"])

class WorkflowPreprocessStreamingTests(LocalStreamingFixture):
    async def test_keyword_relevance_filters_without_vector_model_or_url_fetch(self):
        run = await self.create_workflow({"include": ["独立游戏新作 -> 新作"], "exclude": ["广告"]})

        async def feed(descriptor):
            return [
                {"title": "独立游戏新作《星》公布", "url": "https://example.org/good1",
                 "source_excerpt": "今年值得关注的独立游戏"},
                {"title": "新作预告", "url": "https://example.org/good2",
                 "source_excerpt": "独立游戏新作试玩"},
                {"title": "独立游戏新作《无摘要》公布", "url": "https://example.org/good3"},
                {"title": "独立游戏新作限时广告", "url": "https://example.org/ad",
                 "source_excerpt": "推广"},
                {"title": "今日天气预报", "url": "https://example.org/weather"},
            ]
        await self.execute_with_device(run, feed)
        record = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(record["status"], "success", record.get("summary"))
        self.assertEqual(record["summary"]["filter"]["kept"], 3)
        self.assertNotIn("semantic", record["summary"]["diagnostics"]["funnel"])
        self.assertEqual(self.fetch_url_calls, [])
        self.assertEqual(record["summary"]["filter_excluded_count"], 2)

    def test_snapshot_with_retired_simhash_settings_still_restores(self):
        old = snapshot_settings(self.crawl, FilterSettings())
        old["filter"].update(simhash_max_distance=3, simhash_window_days=30, simhash_recent_limit=2000)
        _, restored = restore_settings(old, self.crawl, FilterSettings())
        self.assertNotIn("simhash_max_distance", restored.model_dump())
        self.assertNotIn("simhash_window_days", restored.model_dump())
        self.assertNotIn("simhash_recent_limit", restored.model_dump())

    async def test_streaming_basic_filter_storage_without_fingerprint(self):
        run = await self.create_workflow({"include": ["独立游戏 -> 游戏"], "exclude": []})
        async def feed(descriptor):
            return [
                {"title": "独立游戏新作公布", "url": "https://example.org/good",
                 "source_excerpt": "独立游戏新作摘要", "content": "完整正文不得进入数据库"},
                {"title": "独立游戏锟斤拷资讯", "url": "https://example.org/garbled"},
                {"title": "独立游戏加微信免费领取", "url": "https://example.org/spam"},
                {"title": "天气预报", "url": "https://example.org/weather"},
            ]
        await self.execute_with_device(run, feed)
        record = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(record["status"], "success", record["summary"])
        self.assertEqual(record["summary"]["filter"]["kept"], 1)
        reasons = record["summary"]["diagnostics"]["not_kept_reasons"]
        self.assertEqual(reasons.get("疑似乱码"), 1)
        self.assertEqual(reasons.get("明显垃圾资讯"), 1)
        self.assertEqual(reasons.get("未命中关键词"), 1)
        async with self.sessions() as session:
            rows = (await session.execute(select(news_items).where(
                news_items.c.owner_id == self.owner))).mappings().all()
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["title"], "独立游戏新作公布")
        self.assertEqual(row["source_excerpt"], "独立游戏新作摘要")
        self.assertEqual(row["source_id"], "wire")
        self.assertNotIn("content", row)
        self.assertNotIn("simhash", row)

    async def test_similar_items_with_different_urls_are_all_kept_without_near_dedup(self):
        keyword = {"include": ["AI -> AI"], "exclude": []}
        title = "AI 芯片新品发布：新一代算力平台亮相"
        description = "某公司发布新一代 AI 芯片，面向数据中心与终端设备。"
        published = "2026-12-16T10:00:00+00:00"
        async def feed(descriptor):
            source = descriptor["source"]["id"]
            if source == "wire":
                return [
                    {"title": title, "url": "https://example.org/ai-a",
                     "source_excerpt": description, "published_at": published},
                    {"title": title, "url": "https://example.org/ai-b",
                     "source_excerpt": description, "published_at": published},
                ]
            return [{"title": title, "url": "https://example.org/ai-c",
                     "source_excerpt": description, "published_at": published}]
        run = await self.create_workflow(keyword, source_ids=("wire", "other"))
        await self.execute_with_device(run, feed)
        record = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(record["status"], "success", record["summary"])
        self.assertEqual(record["summary"]["filter"]["kept"], 3)
        self.assertNotIn("SimHash 近似重复", record["summary"]["diagnostics"]["not_kept_reasons"])
        async with self.sessions() as session:
            rows = (await session.execute(select(news_items).where(
                news_items.c.owner_id == self.owner))).mappings().all()
            source_ids = {row["source_id"] for row in rows}
            self.assertEqual(source_ids, {"wire", "other"})
            self.assertEqual(len(rows), 3)
            for row in rows:
                self.assertEqual(row["source_excerpt"], description)
                self.assertIsNotNone(row["published_at"])
                self.assertNotIn("content", row)

        # 下一轮同来源、相同标题摘要但新 URL 仍是一条新资讯，不再按 SimHash 拦截。
        async def replay(descriptor):
            return [{"title": title, "url": "https://example.org/ai-d",
                     "source_excerpt": description, "published_at": published}]
        second = await self.create_workflow(keyword, source_ids=("wire",))
        await self.execute_with_device(second, replay)
        replay_record = await get_run_record(self.sessions, second, owner_id=self.owner)
        self.assertEqual(replay_record["summary"]["filter"]["kept"], 1)
        async with self.sessions() as session:
            rows = (await session.execute(select(news_items.c.id).where(
                news_items.c.owner_id == self.owner))).all()
        self.assertEqual(len(rows), 4)

    async def test_exact_url_index_updates_same_row_and_db_dedup_does_not_depend_on_redis(self):
        keyword = {"include": ["独立游戏 -> 游戏"], "exclude": []}
        async def first_feed(descriptor):
            return [{"title": "独立游戏新作公布", "url": "https://example.org/same?utm_source=a",
                     "source_excerpt": "第一版描述"}]
        run = await self.create_workflow(keyword)
        await self.execute_with_device(run, first_feed)
        async with self.sessions() as session:
            rows = (await session.execute(select(news_items).where(
                news_items.c.owner_id == self.owner))).mappings().all()
        self.assertEqual(len(rows), 1)
        original_id = rows[0]["id"]
        self.assertEqual(rows[0]["normalized_url"], "https://example.org/same")

        async def second_feed(descriptor):
            return [{"title": "独立游戏新作公布（更新）", "url": "https://example.org/same?utm_source=b",
                     "source_excerpt": "第二版描述"}]
        second = await self.create_workflow(keyword)
        await self.execute_with_device(second, second_feed)
        async with self.sessions() as session:
            rows = (await session.execute(select(news_items).where(
                news_items.c.owner_id == self.owner))).mappings().all()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["id"], original_id)
        self.assertEqual(rows[0]["title"], "独立游戏新作公布（更新）")
        self.assertEqual(rows[0]["source_excerpt"], "第二版描述")


class MetricDefinitionTests(unittest.IsolatedAsyncioTestCase):
    async def test_filter_exit_processing_errors_and_source_failures_are_distinct(self):
        from src.tasks.failures import ErrorRead
        from src.workflow.filter import FilterOutcome
        from src.workflow.pipeline import metric_counts
        from datetime import UTC, datetime

        outcomes = [FilterOutcome(index=i, status=status, reason="业务规则") for i, status in enumerate(
            ("kept", "excluded", "excluded", "insufficient", "failed"))]
        errors = [
            ErrorRead(run_id="00000000-0000-0000-0000-000000000001", stage="fetch",
                      error_type="SourceError", reason="来源失败", occurred_at=datetime.now(UTC)),
            ErrorRead(run_id="00000000-0000-0000-0000-000000000001", stage="filter",
                      error_type="TypeError", reason="处理失败", occurred_at=datetime.now(UTC)),
        ]
        metrics = metric_counts(outcomes, errors, {"source_statuses": {"failed": 3}})
        self.assertEqual(metrics, {"filter_excluded": 3, "processing_errors": 1, "failed_sources": 3})

    async def test_evaluation_exclusions_do_not_become_processing_errors(self):
        from src.workflow.pipeline import metric_counts
        from src.workflow.filter import FilterOutcome
        outcomes = [FilterOutcome(index=i, status="excluded", reason="关键词相关性不足") for i in range(7)]
        self.assertEqual(metric_counts(outcomes, [], {"source_statuses": {"failed": 0}}),
                         {"filter_excluded": 7, "processing_errors": 0, "failed_sources": 0})
