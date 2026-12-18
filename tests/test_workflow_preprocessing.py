"""Workflow pre-processing: basic filter, BM25, exact URL index and SimHash."""
import unittest
from unittest.mock import patch
from uuid import UUID, uuid4

from sqlalchemy import select

from config.filter_settings import FilterSettings
from src.db.tables import news_items
from src.news.filter import filter_items, keyword_outcome
from src.news.parse import NewsItem
from src.news.preprocess import basic_filter_reason, hamming_distance, simhash64
from src.news.relevance import BM25Corpus, bm25_score, build_corpus
from src.service.workflow.ingest import NewsIngestService, RecentFingerprint
from src.service.workflow.rerank import HybridReranker
from src.service.run_service import get_run_record
from test_local_collection_streaming import LocalStreamingFixture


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

    def test_simhash_is_stable_64_bit_and_hamming_counts_differing_bits(self):
        first = simhash64("独立游戏新作公布", "某工作室发布全新独立游戏")
        self.assertEqual(len(first), 16)
        self.assertEqual(first, simhash64("独立游戏新作公布", "某工作室发布全新独立游戏"))
        self.assertEqual(hamming_distance(first, first), 0)
        other = simhash64("全新 AI 芯片发布会", "面向数据中心的算力产品")
        self.assertNotEqual(first, other)
        self.assertEqual(hamming_distance(first, other),
                         (int(first, 16) ^ int(other, 16)).bit_count())

    def test_simhash_index_checks_all_four_bands_and_preserves_source_and_url_boundaries(self):
        url = "https://example.org/original"
        other = "https://example.org/update"
        recent = [RecentFingerprint(url, "wire", 0)]
        index = NewsIngestService(sessions=None, owner_id=None, settings=FilterSettings(),
                                  corpus=None, fingerprints=recent)
        three_bits = 1 | (1 << 16) | (1 << 32)
        four_bits = three_bits | (1 << 48)
        self.assertTrue(index.near_duplicate("wire", other, three_bits))
        self.assertFalse(index.near_duplicate("wire", other, four_bits))
        self.assertFalse(index.near_duplicate("wire", url, three_bits))
        self.assertFalse(index.near_duplicate("another", other, three_bits))

        wider = NewsIngestService(sessions=None, owner_id=None,
                                  settings=FilterSettings(simhash_max_distance=4),
                                  corpus=None, fingerprints=recent)
        self.assertTrue(wider.near_duplicate("wire", other, four_bits))

    def test_bm25_title_weight_prefers_title_match_and_threshold_can_exclude(self):
        corpus = build_corpus([("agent 发布", "模型 上市"), ("天气 预报", "今日 气温")], title_weight=3.0)
        title_score = bm25_score("agent", "agent 发布", "", corpus, title_weight=3.0)
        description_score = bm25_score("agent", "其他 新闻", "agent 发布", corpus, title_weight=3.0)
        self.assertGreater(title_score, description_score)
        self.assertGreater(title_score, 0)
        settings = FilterSettings(keyword={"include": ["agent -> AI"]})
        self.assertEqual(keyword_outcome(news(title="agent 发布"), 0, settings, corpus=corpus).status, "kept")
        strict = FilterSettings(keyword={"include": ["agent -> AI"]}, bm25_min_score=1000)
        excluded = keyword_outcome(news(title="agent 发布"), 0, strict, corpus=corpus)
        self.assertEqual(excluded.status, "excluded")
        self.assertEqual(excluded.tags, [])

    def test_unfiltered_task_does_not_apply_topic_relevance(self):
        settings = FilterSettings(keyword={"include": [], "exclude": []})
        result = keyword_outcome(news(title="普通天气预报", url="https://example.org/weather"), 0, settings)
        self.assertEqual(result.status, "kept")
        self.assertEqual(result.tags, ["未分类"])

    async def test_hybrid_semantic_filter_handles_missing_model(self):
        class FakeEmbedder:
            version = "fake-bge"
            def encode(self, texts):
                vectors = []
                for value in texts:
                    if "新作" in value or value == "独立游戏":
                        vectors.append([1.0, 0.0])
                    else:
                        vectors.append([0.0, 1.0])
                return vectors

        settings = FilterSettings(keyword={"include": ["独立游戏 -> 游戏"]}, hybrid_threshold=0.5)
        self.assertIsNone(HybridReranker.create(FilterSettings(keyword={"include": [], "exclude": []})))
        missing = FilterSettings(keyword={"include": ["独立游戏 -> 游戏"]},
                                 embedding_model_path="/nonexistent/model.onnx")
        self.assertIsNone(HybridReranker.create(missing))
        items = [news(title="独立游戏新作公布", url="https://example.org/a"),
                 news(title="独立游戏活动公告", url="https://example.org/b")]
        from src.news.filter import BasicFilter
        outcomes = await filter_items(items, settings, matcher=BasicFilter(settings))
        self.assertEqual([outcome.status for outcome in outcomes], ["kept", "kept"])
        reranked = HybridReranker(settings, FakeEmbedder()).rerank(items, outcomes)
        self.assertEqual([outcome.status for outcome in reranked], ["kept", "excluded"])
        self.assertEqual(reranked[1].reason, "语义相似度不足")
        self.assertEqual(reranked[1].tags, [])

    def test_bge_keeps_only_the_classes_above_the_threshold(self):
        class Embedder:
            def encode(self, texts):
                return [[1, 0] if text != "音乐" else [0, 1] for text in texts]

        from src.news.filter import FilterOutcome
        from src.news.parse import NewsItem
        candidate = NewsItem(channel="feed", source="wire", title="独立游戏音乐",
                             url="https://example.org/game")
        settings = FilterSettings(keyword={"include": ["独立游戏 -> 游戏", "音乐 -> 音乐"]})
        outcomes = [FilterOutcome(index=0, status="kept", reason="测试", tags=["游戏", "音乐"])]
        result = HybridReranker(settings, Embedder()).rerank([candidate], outcomes)
        self.assertEqual(result[0].tags, ["游戏"])

    def test_hybrid_similarity_fuses_dense_cosine_and_sparse_weights(self):
        from src.news.embedding import HybridVector, hybrid_similarity, sparse_cosine

        same = HybridVector(dense=(1.0, 0.0), sparse={1: 2.0})
        dense_only_match = HybridVector(dense=(1.0, 0.0), sparse={2: 1.0})
        self.assertAlmostEqual(sparse_cosine({1: 1.0}, {1: 3.0}), 1.0)
        self.assertEqual(sparse_cosine({1: 1.0}, {2: 1.0}), 0.0)
        kwargs = {"dense_weight": 0.6, "sparse_weight": 0.4}
        self.assertAlmostEqual(hybrid_similarity(same, same, **kwargs), 1.0)
        # 稠密完全一致（映射后 1.0）但稀疏词权重无交集，融合分为 0.6。
        self.assertAlmostEqual(hybrid_similarity(same, dense_only_match, **kwargs), 0.6)
        with self.assertRaises(ValueError):
            hybrid_similarity(same, same, dense_weight=0, sparse_weight=0)

    async def test_high_dense_cosine_passes_without_sparse_overlap(self):
        import math
        from src.news.embedding import HybridVector
        from src.news.filter import BasicFilter

        class Embedder:
            version = "fake-bge"
            def encode_hybrid(self, texts):
                vectors = []
                for text in texts:
                    if text == "独立游戏 / 更新":
                        vectors.append(HybridVector(dense=(1.0, 0.0), sparse={1: 1.0}))
                    elif text == "Indie game update":
                        vectors.append(HybridVector(
                            dense=(0.9, math.sqrt(1 - 0.81)), sparse={2: 1.0}))
                    else:
                        vectors.append(HybridVector(
                            dense=(0.7, math.sqrt(1 - 0.49)), sparse={2: 1.0}))
                return vectors

        section = str(uuid4())
        settings = FilterSettings(keyword={"topics": [{"id": str(uuid4()), "title": "独立游戏", "sections": [{
            "id": section, "title": "更新", "keywords": ["不会用作查询向量"]}]}]},
            hybrid_threshold=0.6, hybrid_dense_threshold=0.8)
        cross_language = news(title="Indie game update", url="https://example.org/cross-language")
        weak = news(title="弱相关报道", url="https://example.org/weak")
        outcomes = await filter_items([cross_language, weak], settings, matcher=BasicFilter(settings))
        reranked = HybridReranker(settings, Embedder()).rerank([cross_language, weak], outcomes)
        # 稠密余弦 0.9、稀疏余弦 0：融合分只有 0.57，但稠密兜底让它仍然通过。
        self.assertEqual([o.status for o in reranked], ["kept", "excluded"])
        self.assertEqual(reranked[0].tags, ["独立游戏 / 更新"])
        self.assertEqual(reranked[1].reason, "语义相似度不足")

    async def test_hybrid_semantic_filter_accepts_paraphrases_without_keyword_gate(self):
        from src.news.embedding import HybridVector
        from src.news.filter import BasicFilter

        class Embedder:
            version = "fake-bge"
            def encode_hybrid(self, texts):
                return [
                    HybridVector(dense=(1.0, 0.0), sparse={1: 1.0}) if "独立游戏" in text
                    else HybridVector(dense=(0.0, 1.0), sparse={2: 1.0})
                    for text in texts
                ]

        section = str(uuid4())
        settings = FilterSettings(keyword={"topics": [{"id": str(uuid4()), "title": "独立游戏", "sections": [{
            "id": section, "title": "更新", "keywords": ["独立游戏版本更新"]}]}]},
            hybrid_threshold=0.6)
        missed = news(title="独立游戏新内容公布", url="https://example.org/coverage-miss")
        unrelated = news(title="天气预报", url="https://example.org/unrelated")
        outcomes = await filter_items([missed, unrelated], settings, matcher=BasicFilter(settings))
        self.assertEqual([o.status for o in outcomes], ["kept", "kept"])
        rescued = HybridReranker(settings, Embedder()).rerank([missed, unrelated], outcomes)
        self.assertEqual([o.status for o in rescued], ["kept", "excluded"])
        self.assertEqual(rescued[0].tags, ["独立游戏 / 更新"])
        self.assertEqual(rescued[0].reason, "语义匹配通过")
        self.assertEqual(rescued[1].reason, "语义相似度不足")


class WorkflowPreprocessStreamingTests(LocalStreamingFixture):
    async def test_streaming_basic_filter_bm25_and_simhash_storage(self):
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
        self.assertEqual(reasons.get("语义相似度不足"), 1)
        async with self.sessions() as session:
            rows = (await session.execute(select(news_items).where(
                news_items.c.owner_id == self.owner))).mappings().all()
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["title"], "独立游戏新作公布")
        self.assertEqual(row["source_excerpt"], "独立游戏新作摘要")
        self.assertEqual(row["source_id"], "wire")
        self.assertEqual(len(row["simhash"]), 16)
        self.assertEqual(row["simhash"], simhash64("独立游戏新作公布", "独立游戏新作摘要"))
        self.assertNotIn("content", row)

    async def test_simhash_blocks_same_source_near_duplicate_but_keeps_cross_source(self):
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
        self.assertEqual(record["summary"]["filter"]["kept"], 2)
        self.assertEqual(record["summary"]["diagnostics"]["not_kept_reasons"].get("SimHash 近似重复"), 1)
        async with self.sessions() as session:
            rows = (await session.execute(select(news_items).where(
                news_items.c.owner_id == self.owner))).mappings().all()
            source_ids = {row["source_id"] for row in rows}
            self.assertEqual(source_ids, {"wire", "other"})
            self.assertEqual(len(rows), 2)
            for row in rows:
                self.assertEqual(row["simhash"], simhash64(title, description))
                self.assertEqual(row["source_excerpt"], description)
                self.assertIsNotNone(row["published_at"])
                self.assertNotIn("content", row)

        # 下一轮采集仍能从数据库近期指纹发现同来源的近似重复；不依赖 Redis 去重。
        async def replay(descriptor):
            return [{"title": title, "url": "https://example.org/ai-d",
                     "source_excerpt": description, "published_at": published}]
        second = await self.create_workflow(keyword, source_ids=("wire",))
        await self.execute_with_device(second, replay)
        replay_record = await get_run_record(self.sessions, second, owner_id=self.owner)
        self.assertEqual(replay_record["summary"]["filter"]["kept"], 0)
        self.assertEqual(replay_record["summary"]["diagnostics"]["not_kept_reasons"].get("SimHash 近似重复"), 1)

    async def test_streaming_hybrid_rerank_vetoes_low_similarity(self):
        class FakeReranker:
            def rerank(self, items, outcomes):
                for index, outcome in enumerate(outcomes):
                    if outcome.status != "kept":
                        continue
                    if "旧闻" in items[index].title:
                        outcomes[index] = outcome.model_copy(update={
                            "status": "excluded", "reason": "语义相似度不足", "tags": []})
                    else:
                        outcomes[index] = outcome.model_copy(update={
                            "status": "kept", "reason": "语义匹配通过", "tags": ["游戏"]})
                return outcomes

        run = await self.create_workflow({"include": ["独立游戏 -> 游戏"], "exclude": []})

        async def feed(descriptor):
            return [
                {"title": "独立游戏新作公布", "url": "https://example.org/hybrid-good"},
                {"title": "独立游戏旧闻回顾", "url": "https://example.org/hybrid-veto"},
            ]

        with patch("src.service.workflow.pipeline.HybridReranker.create",
                   return_value=FakeReranker()):
            await self.execute_with_device(run, feed)
        record = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(record["summary"]["filter"]["kept"], 1)
        self.assertEqual(record["summary"]["diagnostics"]["not_kept_reasons"].get("语义相似度不足"), 1)

    async def test_streaming_calls_hybrid_rerank_for_all_basic_filtered_candidates(self):
        called = []

        class FakeReranker:
            def rerank(self, items, outcomes):
                called.append(True)
                return [outcome.model_copy(update={
                    "status": "kept", "reason": "语义匹配通过",
                    "tags": ["更新"],
                }) if outcome.status == "kept" else outcome for outcome in outcomes]

        run = await self.create_workflow({"include": ["独立游戏版本更新 -> 更新"], "exclude": []})

        async def feed(descriptor):
            return [{"title": "独立游戏新内容公布", "url": "https://example.org/semantic-only"}]

        with patch("src.service.workflow.pipeline.HybridReranker.create",
                   return_value=FakeReranker()):
            await self.execute_with_device(run, feed)
        record = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertTrue(called)
        self.assertEqual(record["summary"]["filter"]["kept"], 1)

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
        self.assertEqual(rows[0]["simhash"],
                         simhash64("独立游戏新作公布（更新）", "第二版描述"))


class MetricDefinitionTests(unittest.IsolatedAsyncioTestCase):
    async def test_filter_exit_processing_errors_and_source_failures_are_distinct(self):
        from src.db.failures import ErrorRead
        from src.news.filter import FilterOutcome
        from src.service.workflow.pipeline import metric_counts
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
        from src.service.workflow.pipeline import metric_counts
        from src.news.filter import FilterOutcome
        outcomes = [FilterOutcome(index=i, status="excluded", reason="语义相似度不足") for i in range(7)]
        self.assertEqual(metric_counts(outcomes, [], {"source_statuses": {"failed": 0}}),
                         {"filter_excluded": 7, "processing_errors": 0, "failed_sources": 0})
