"""Workflow 关键词相关性筛选只读标题/摘要、不回取正文，以及来源失败隔离。"""
import unittest
from uuid import uuid4

from sqlalchemy import select
from config.filter_settings import FilterSettings
from config.snapshot_settings import restore_settings, snapshot_settings
from src.db.tables import news_items
from src.workflow.filter import filter_items
from src.news.models import NewsItem
from src.sources.errors import SourceError
from src.tasks.runs import get_run_record
from tests.workflow.test_local_collection_streaming import LocalStreamingFixture


def keyword():
    return {"topics": [{"id": str(uuid4()), "title": "科技",
        "sections": [{"id": str(uuid4()), "title": "智能体", "keywords": ["agent"]}]}], "exclude": ["广告"]}


class KeywordWorkflowTests(LocalStreamingFixture):
    async def test_topic_workflow_filters_metadata_and_never_fetches_body(self):
        settings = FilterSettings(keyword=keyword())
        old = snapshot_settings(self.crawl, settings)
        old["crawl"]["history_min_content_chars"] = 1
        _, restored = restore_settings(old, self.crawl, FilterSettings())
        self.assertEqual(restored.keyword.groups(), settings.keyword.groups())
        run = await self.create_workflow(settings.keyword.model_dump(mode="json"))

        async def feed(descriptor):
            return [{"title": "Agent 发布", "source_excerpt": "已有摘要", "url": "https://example.org/kept", "content": ""},
                    {"title": "天气", "source_excerpt": "已有摘要", "url": "https://example.org/dropped", "content": "agent"}]
        await self.execute_with_device(run, feed)
        record = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(record["status"], "success", record["summary"])
        self.assertEqual(self.fetch_url_calls, [])
        self.assertNotIn("semantic", record["config_snapshot"])
        async with self.sessions() as session:
            rows = (await session.execute(select(news_items).where(news_items.c.owner_id == self.owner))).mappings().all()
        self.assertEqual([row["title"] for row in rows], ["Agent 发布"])
        self.assertEqual(rows[0]["tags"], ["科技 / 智能体"])
        report = await self.client.get(f"/api/runs/{run}/report", headers=self.web_headers)
        self.assertEqual(report.status_code, 200, report.text)
        self.assertIn("Agent 发布", report.text)

    async def test_one_source_failure_does_not_crash_filtering(self):
        run = await self.create_workflow(keyword(), source_ids=("wire", "other"))
        async def feed(descriptor):
            if descriptor["source"]["id"] == "wire":
                raise SourceError("来源不可用")
            return [{"title": "Agent 公告", "source_excerpt": "已有摘要", "url": "https://example.org/available"}]
        await self.execute_with_device(run, feed)
        record = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(record["status"], "partial", record["summary"])
        self.assertEqual(record["summary"]["filter"]["kept"], 1)
        self.assertEqual(self.fetch_url_calls, [])


class KeywordMetadataTests(unittest.IsolatedAsyncioTestCase):
    async def test_only_title_and_source_excerpt_are_scored(self):
        settings = FilterSettings(keyword=keyword())
        items = [NewsItem(channel="feed", source="wire", title=title, source_excerpt=excerpt, content=body,
                          url=f"https://example.org/{i}") for i, (title, excerpt, body) in enumerate([
            ("Agent 发布", "", ""), ("新进展", "AGENT 更新", ""),
            ("天气", "", "agent"), ("Agent 广告", "", "")])]
        outcomes = await filter_items(items, settings)
        self.assertEqual([o.status for o in outcomes], ["kept", "kept", "excluded", "excluded"])
        self.assertEqual(outcomes[0].tags, ["科技 / 智能体"])
        self.assertEqual(outcomes[3].reason, "命中排除关键词")
        self.assertEqual(outcomes[2].reason, "未命中关键词")
