"""多词检索的实际数据库排序、合并分页、隔离与 Agent 引用流程。"""
from datetime import timedelta
from unittest.mock import patch
from uuid import UUID

from sqlalchemy import select, update

from config.agent_settings import AgentSettings
from config.crawl_settings import CrawlSettings
from src.analysis.agent.models import AgentAction
from src.llm.client import AISettings
from src.analysis.store import AnalysisStore
from src.analysis.candidate_cache import CandidateCache
from src.db.database import now
from src.news.persistence import save_collected_news
from src.db.tables import collection_observations, news_items
from src.news.identity import item_identity
from src.workflow.filter import FilterOutcome
from src.news.models import NewsItem
from src.news.library import list_news, search_news_ranked
from src.tasks.runs import begin_run, require_run, submit_run
from src.analysis.tools.news_tools import NewsTools, ReadArgs, SearchArgs
from src.runtime.worker import execute_run
from tests.accounts.test_accounts import AccountDatabaseFixture
from tests.analysis.test_agent_loop import ScriptedModel


class NewsSearchTests(AccountDatabaseFixture):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.owner = UUID((await self.register())["id"])

    def item(self, name, title, content="", **kwargs):
        return NewsItem(channel="feed", source="feed", title=title,
                        url=f"https://news.example/{name}", content=content, **kwargs)

    async def seed(self, items, owner=None):
        owner = self.owner if owner is None else owner
        run = await submit_run(self.sessions, {"fixture": "seed"}, owner_id=owner)
        await begin_run(self.sessions, run, {})
        async with self.sessions.begin() as session:
            await save_collected_news(session, run, now(), items, items, [
                FilterOutcome(index=index, status="kept", reason="fixture") for index in range(len(items))])

    def snapshot(self):
        return {"execution": {"task_type": "agent", "resolved_mode": "agent"}, "analysis": {
            "news_search_protocol": "terms_v2", "content_output_protocol": "content_only_v1", "question": "Nova recall", "prompt": "fixture",
            "collection": CrawlSettings(_env_file=None).model_dump(mode="json", exclude={"newsnow": {"headers"}}),
            "ai": AISettings(provider="deepseek", models=["fixture"]).model_dump(mode="json", exclude={"url", "api_key"}),
            "limits": AgentSettings(_env_file=None).effective_limits()}}

    async def store(self):
        snapshot = self.snapshot()
        run = await submit_run(self.sessions, snapshot, owner_id=self.owner)
        version, _ = await begin_run(self.sessions, run, snapshot)
        store = AnalysisStore(self.sessions, run, version, snapshot["analysis"])
        await store.open()
        return store

    async def test_global_ranking_pagination_and_scope(self):
        old = now() - timedelta(days=1)
        title = self.item("title", "Nova 发布召回通告", observed_at=old)
        body = self.item("body", "Nova", content="电池召回", observed_at=now())
        one = self.item("one", "Other", content="Nova", observed_at=now())
        await self.seed([title, body, one])
        other = UUID((await self.register("second"))["id"])
        await self.seed([self.item("private", "Nova 召回")], owner=other)
        staged = self.item("stage", "Nova 召回")
        candidates = {str(item_identity(staged, self.owner)): staged}
        async def search(offset):
            return await search_news_ranked(self.sessions, query="Nova,召回", candidates=candidates,
                                            owner_id=self.owner, limit=2, offset=offset)
        first, second = await search(0), await search(2)
        self.assertEqual(first["total"], 4)
        ids = [str(row["id"]) for row in first["items"] + second["items"]]
        self.assertEqual(ids, [str(item_identity(item, self.owner)) for item in (staged, title, body, one)])
        self.assertEqual([str(row["id"]) for row in (await search(0))["items"]], ids[:2])
        literal = await list_news(self.sessions, status=None, source_id=None, q="Nova,召回",
                                  limit=10, offset=0, owner_id=self.owner)
        self.assertEqual(literal["total"], 0)
        self.assertEqual((await search_news_ranked(self.sessions, query="%", owner_id=self.owner))["total"], 0)

    async def test_partial_candidate_does_not_hide_body_and_filters_stay_isolated(self):
        stamp = now()
        item = self.item("deep", "Nova", content="背景材料 " * 150 + "电池召回原文", published_at=stamp)
        await self.seed([item])
        store = await self.store()
        await store.retain_candidate_evidence([item.model_copy(update={"content": ""})])
        tools = NewsTools(self.sessions, store, owner_id=self.owner)
        result = await tools.search(SearchArgs(query="召回"))
        self.assertEqual(result["total"], 1)
        hit = result["items"][0]
        self.assertIn("电池召回原文", hit["content"])
        title_result = await tools.search(SearchArgs(query="Nova", search_field="title"))
        self.assertTrue(title_result["items"][0]["content"])
        self.assertNotIn("content_available", hit)
        self.assertNotIn("match_excerpt", hit)
        read = await tools.read(ReadArgs(news_item_id=UUID(hit["news_item_id"]), offset=700))
        self.assertIn("电池召回原文", read["content"])
        async with self.sessions.begin() as session:
            await session.execute(update(news_items).where(news_items.c.id == item_identity(item, self.owner)).values(
                source_id="new-source"))
        result = await search_news_ranked(self.sessions, query="Nova 召回", source_id="feed", owner_id=self.owner,
                                         published_after=stamp - timedelta(seconds=1))
        self.assertEqual(result["total"], 1)
        self.assertEqual((await search_news_ranked(self.sessions, query="召回", owner_id=self.owner,
                         search_field="title"))["total"], 0)
        self.assertEqual((await search_news_ranked(self.sessions, query="召回", owner_id=self.owner,
                         published_before=stamp - timedelta(seconds=1)))["total"], 0)

    async def test_agent_can_cite_body_match_excerpt_without_extra_read(self):
        item = self.item("quote", "Nova", content="背景 " * 400 + "官方召回证据")
        await self.seed([item])
        identity = str(item_identity(item, self.owner))
        snapshot = self.snapshot()
        run = await submit_run(self.sessions, snapshot, owner_id=self.owner)
        model = ScriptedModel(
            AgentAction(tool_calls=[{"name": "search_news", "arguments": {"query": "Nova,召回"}}]),
            AgentAction(final={"summary": "发现召回证据", "findings": [{"text": "发现召回证据",
                "citations": [{"news_item_id": identity, "quote": "官方召回证据"}]}], "limitations": []}))
        with patch.object(CandidateCache, "_call", side_effect=ConnectionError("缓存不可达")):
            await execute_run(run, session_factory=self.sessions, ai_client=model)
        result = await require_run(self.sessions, run, owner_id=self.owner)
        self.assertEqual(result["status"], "success")
        self.assertEqual([s["news_item_id"] for s in result["summary"]["sources"]], [identity])
        async with self.sessions() as session:
            observations = (await session.execute(select(collection_observations.c.run_id).where(
                collection_observations.c.news_item_id == UUID(identity)))).scalars().all()
            self.assertEqual(len(observations), 1)
            self.assertNotIn(run, observations)
        tool = next(tool for tool in model.calls[0]["tools"] if tool["name"] == "search_news")
        self.assertEqual(tool["version"], "2")

    async def test_old_search_protocol_keeps_literal_semantics(self):
        item = self.item("legacy", "Nova model", content="官方召回证据")
        await self.seed([item])
        old = NewsTools(self.sessions, owner_id=self.owner, search_protocol="literal_v1")
        new = NewsTools(self.sessions, owner_id=self.owner)
        self.assertEqual((await old.execute("search_news", old.validate("search_news",
            {"query": "Nova 召回"})))["total"], 0)
        self.assertEqual((await new.execute("search_news", new.validate("search_news",
            {"query": "Nova 召回"})))["total"], 1)
        self.assertEqual(old.tools["search_news"].version, "1")
