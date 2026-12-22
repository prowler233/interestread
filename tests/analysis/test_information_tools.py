"""用模拟来源和真实任务/会话验证刷新、平台搜索及共享预算。"""
import asyncio
import json
from uuid import UUID
from unittest import TestCase
from unittest.mock import patch

import httpx
from sqlalchemy import select

from config.agent_settings import AgentSettings
from config.crawl_settings import CrawlSettings, NewsNowSettings, NewsNowSource, PlatformSettings, PlatformSource, RAJSettings, RAJSource
from src.analysis.agent.hooks import HookRegistry
from src.analysis.agent.models import AgentAction
from src.llm.client import AISettings
from src.analysis.store import AnalysisStore
from src.analysis.candidate_cache import CandidateCache
from src.db.tables import analysis_sessions, analysis_tool_calls
from src.sources.collect import collect_result
from src.news.identity import item_identity
from src.news.models import NewsItem
from src.tasks.runs import require_run, resume_run, submit_run
from src.runtime.worker import execute_run
from tests.accounts.test_accounts import AccountDatabaseFixture
from tests.analysis.test_agent_loop import ScriptedModel


class DeliveryTests(TestCase):
    def test_clipped_result_preserves_a_usable_page_and_continuation(self):
        from src.analysis.agent.loop import bounded_result
        from src.analysis.tools.news_tools import align_delivery
        items = [{"news_item_id": str(i), "url": "https://example.org/" + str(i),
                  "content": "文" * 1000} for i in range(20)]
        result = bounded_result({"items": items, "has_more": False, "limit": 20, "offset": 20,
            "statistics": {"matched_count": 20, "returned_count": 20}}, 1000, align_delivery)
        count = len(result["items"])
        self.assertTrue(0 < count < 20)
        self.assertEqual((result["limit"], result["offset"]), (count, 20))
        self.assertEqual(result["statistics"], {"matched_count": 20, "returned_count": count})
        self.assertTrue(result["has_more"])
        page = bounded_result({**items[0], "has_more": False, "offset": 400, "content_length": 1400},
            1000, align_delivery)
        self.assertTrue(page["has_more"])
        self.assertLess(page["offset"] + len(page["content"]), page["content_length"])
