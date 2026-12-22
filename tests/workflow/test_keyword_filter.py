"""多信号关键词相关性筛选、平台查询词生成与任务筛选快照。"""
import os
import unittest
from unittest.mock import patch

from config.crawl_settings import CrawlSettings, PlatformSource
from config.filter_settings import FilterSettings, KeywordSettings
from config.snapshot_settings import restore_settings, snapshot_settings
from src.workflow.filter import KeywordFilter, build_search_queries, filter_items
from src.workflow.keywords import score_keyword, tokenize
from src.news.models import NewsItem


def news(title, url, excerpt="", **updates):
    return NewsItem(channel="feed", source="wire", title=title, url=url,
                    source_excerpt=excerpt, **updates)


def topic(section_id, keywords, title="新作与发售"):
    return {"topics": [{"id": "7cfda908-a91c-4e9f-9d56-62922e4e944e", "title": "独立游戏",
                        "sections": [{"id": section_id, "title": title, "keywords": keywords}]}]}


class KeywordRelevanceTests(unittest.IsolatedAsyncioTestCase):
    def test_tokenizer_mixes_cjk_bigrams_and_ascii_words(self):
        self.assertEqual(tokenize("独立游戏 Steam Next Fest 2026"),
                         ["独立", "立游", "游戏", "steam", "next", "fest", "2026"])
        self.assertEqual(tokenize("ＡＧＥＮＴ"), ["agent"])

    def test_multi_signal_score_rewards_exact_phrase_and_title_hits(self):
        exact = score_keyword("独立游戏新作", "独立游戏新作《星》公布")
        self.assertTrue(exact.passed_gate)
        self.assertTrue(exact.phrase)
        self.assertEqual(exact.score, 1.0)
        # 词形变化/新增修饰词：少一个二元词元，靠覆盖率 + 标题权重 + 邻接度通过。
        varied = score_keyword("独立游戏新作", "独立游戏最新作公布")
        self.assertTrue(varied.passed_gate)
        self.assertTrue(0.72 <= varied.score < 1.0)
        self.assertFalse(varied.phrase)
        # 只有题头词「独立游戏」而缺少「新作」：覆盖率 3/5 但邻接度不足，低于阈值。
        weak = score_keyword("独立游戏新作", "独立游戏开发日志")
        self.assertTrue(weak.passed_gate)
        self.assertLess(weak.score, 0.72)
        # 同一个词命中标题比只命中来源摘要得分更高。
        in_title = score_keyword("agent", "Agent 发布")
        in_excerpt = score_keyword("agent", "新进展", "AGENT 更新")
        self.assertTrue(in_title.passed_gate and in_excerpt.passed_gate)
        self.assertGreater(in_title.score, in_excerpt.score)

    def test_gate_requires_all_whitespace_words_and_ascii_whole_words(self):
        self.assertTrue(score_keyword("Steam 新品节", "Steam新品节取消").passed_gate)
        self.assertFalse(score_keyword("Steam 新品节", "这是Steam史上最大的危机").passed_gate)
        self.assertTrue(score_keyword("indie game release", "New INDIE GAME gets a release date").passed_gate)
        self.assertFalse(score_keyword("indie game release", "indie game demo").passed_gate)
        # 英文/数字整词必须命中，不能只靠中文部分覆盖。
        self.assertFalse(score_keyword("Steam 新品节", "新品节活动").passed_gate)
        # 空白分隔的中文词是 AND，不能只命中前半段。
        self.assertFalse(score_keyword("独立游戏 推荐", "独立游戏新作公布").passed_gate)
        self.assertEqual(score_keyword("独立游戏", "   ").score, 0.0)

    def test_multi_word_keywords_require_local_cooccurrence(self):
        # 同一作者的推文：独立游戏、Steam、更新在同一小段里，是真命中。
        good = "独立游戏《致下一个黎明》新增遮挡隐藏，防止镜头跳变\n目前游戏正在Steam测试中，欢迎前来试玩（新内容和修复还没更新到steam）"
        accepted = score_keyword("Steam 独立游戏 更新", good)
        self.assertTrue(accepted.passed_gate)
        self.assertGreaterEqual(accepted.score, 0.72)
        # 长文先讲 AI 更新、隔了很多段才提到独立游戏和 Steam，不能拼成命中。
        bad = "AI 动态\nOpenAI 官方更新说明。" + "这是无关的填充内容。" * 30 + "国产独立游戏《黑漆漆》上线 Steam。"
        rejected = score_keyword("Steam 独立游戏 更新", bad)
        self.assertFalse(rejected.passed_gate)
        self.assertEqual(rejected.score, 0.0)
        # 两个空格词的规则同样要求邻近：DLC 与独立游戏不能相隔一大段。
        far = "独立游戏开发者谈未来。" + "其他行业的新闻。" * 25 + "Steam 新 DLC 已上架。"
        self.assertFalse(score_keyword("独立游戏 DLC", far).passed_gate)
        close = "独立游戏《星》推出全新 DLC，现已发售。"
        self.assertTrue(score_keyword("独立游戏 DLC", close).passed_gate)

    async def test_filter_outcomes_cover_partial_match_exclusion_and_provenance(self):
        section = "54bd55fa-6726-4c72-9aaf-90560ebfc063"
        settings = FilterSettings(keyword={
            **topic(section, ["独立游戏新作", "Steam 新品节", "indie game release"]),
            "exclude": ["广告"],
        })
        items = [
            news("独立游戏新作《星》公布发售日", "https://example.org/a"),
            news("这个周末有什么活动", "https://example.org/b", "来参加 Steam 新品节试玩"),
            news("New indie game gets a release date", "https://example.org/c"),
            news("独立游戏新作但这是广告", "https://example.org/d"),
            news("今日天气预报", "https://example.org/e"),
            news("独立游戏开发日志", "https://example.org/f"),
        ]
        outcomes = await filter_items(items, settings)
        self.assertEqual([x.status for x in outcomes],
                         ["kept", "kept", "kept", "excluded", "excluded", "excluded"])
        self.assertTrue(all(x.tags == ["独立游戏 / 新作与发售"] for x in outcomes[:3]))
        self.assertEqual(outcomes[0].reason, "命中关键词规则")
        self.assertEqual(outcomes[3].reason, "命中排除关键词")
        self.assertEqual(outcomes[4].reason, "未命中关键词")
        self.assertEqual(outcomes[5].reason, "关键词相关性不足")

        # 搜索来源只检查发起该查询的小标题；热榜/Feed 可以匹配任意小标题。
        multi = FilterSettings(keyword={"topics": [{
            "id": "7cfda908-a91c-4e9f-9d56-62922e4e944e", "title": "独立游戏",
            "sections": [
                {"id": "f8e1f13b-6ae6-4ddb-8691-fdcb411cf1b6", "title": "开发幕后",
                 "keywords": ["独立游戏开发"]},
                {  "id": section, "title": "新作与发售", "keywords": ["独立游戏新作"]},
            ],
        }], "exclude": []})
        item = news("独立游戏开发日志", "https://example.org/g",
                    search_query="独立游戏新作", search_tags=[section])
        excluded = KeywordFilter(multi).outcome(item)
        self.assertEqual(excluded.status, "excluded")
        kept = KeywordFilter(multi).outcome(item.model_copy(update={"search_query": "", "search_tags": []}))
        self.assertEqual(kept.status, "kept")
        self.assertEqual(kept.tags, ["独立游戏 / 开发幕后"])

    def test_thresholds_are_configurable(self):
        strict = FilterSettings(keyword=topic("54bd55fa-6726-4c72-9aaf-90560ebfc063", ["独立游戏新作"]),
                                keyword_min_score=0.8)
        item = news("独立游戏最新作公布", "https://example.org/a")
        self.assertEqual(KeywordFilter(strict).outcome(item).status, "excluded")
        loose = strict.model_copy(update={"keyword_min_score": 0.7})
        self.assertEqual(KeywordFilter(loose).outcome(item).status, "kept")
        no_partial = strict.model_copy(update={"keyword_min_coverage": 0.99, "keyword_min_score": 0.5})
        self.assertEqual(KeywordFilter(no_partial).outcome(item).status, "excluded")

    def test_snapshot_keeps_keyword_thresholds_and_ignores_retired_vector_fields(self):
        crawl = CrawlSettings(_env_file=None, newsnow={"enabled": False}, RAJ={"enabled": False},
                              platforms={"enabled": False})
        settings = FilterSettings(keyword=topic("54bd55fa-6726-4c72-9aaf-90560ebfc063", ["独立游戏新作"]),
                                  keyword_min_coverage=0.7, keyword_min_score=0.8)
        old = snapshot_settings(crawl, settings)
        self.assertEqual(old["filter"]["keyword_min_score"], 0.8)
        self.assertNotIn("filter_mode", old["filter"])
        old["filter"].update({"filter_mode": "hybrid", "hybrid_threshold": 0.6,
                              "embedding_model_path": "/old/model.onnx",
                              "hybrid_dense_weight": 0.6})
        restored = restore_settings(old, crawl, FilterSettings())[1]
        self.assertEqual(restored.keyword_min_coverage, 0.7)
        self.assertEqual(restored.keyword_min_score, 0.8)
        self.assertFalse(hasattr(restored, "filter_mode"))
        self.assertFalse(hasattr(restored, "embedding_model_path"))

    def test_preference_schema_rejects_removed_vector_fields(self):
        from pydantic import ValidationError

        from src.contracts.schemas import UserPreferencesBody
        self.assertIsNotNone(UserPreferencesBody())
        for retired in ({"filter_mode": "keyword"}, {"hybrid_threshold": 0.5}):
            with self.subTest(retired=retired), self.assertRaises(ValidationError):
                UserPreferencesBody(**retired)


class SearchQueryTests(unittest.IsolatedAsyncioTestCase):
    def crawl(self):
        search = PlatformSource(id="search", name="搜索", site="example", command="search",
            args=["{query}"], fields={"title": "title", "url": "url"})
        fixed = search.model_copy(update={"id": "fixed", "query": "已有查询"})
        return CrawlSettings(_env_file=None, platforms={"sources": [search, fixed]},
                             newsnow={"enabled": False}, RAJ={"enabled": False})

    async def test_keyword_queries_are_split_without_calling_model(self):
        settings = FilterSettings(keyword={
            "include": ["Agent&开源, 模型 -> AI"], "exclude": ["广告"]})
        with patch("src.llm.client.AIClient", side_effect=AssertionError("采集不得调用模型")):
            queries = await build_search_queries(self.crawl(), settings)
        self.assertEqual(queries, {"search": ["(Agent 开源) OR 模型"]})

    def test_global_match_option_is_rejected(self):
        for value in ("any", "all"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                KeywordSettings(match=value)

    async def test_missing_keywords_only_disable_automatic_search(self):
        errors = []
        async def report(error):
            errors.append(error)
        queries = await build_search_queries(self.crawl(), FilterSettings(), on_error=report)
        self.assertEqual(queries, {"search": []})
        self.assertEqual([e.source_id for e in errors], ["search"])

    def test_resume_keeps_saved_keywords_despite_current_environment(self):
        crawl = self.crawl()
        original = FilterSettings(keyword={"include": ["Agent -> AI"]})
        snapshot = snapshot_settings(crawl, original)
        with patch.dict(os.environ, {"FILTER_KEYWORD__INCLUDE": '["天气"]'}):
            current = FilterSettings()
            _, restored = restore_settings(snapshot, crawl, current)
        self.assertEqual(restored.keyword.include, ["Agent -> AI"])
        self.assertNotIn("ai", snapshot["filter"])
        self.assertNotIn("prompt", snapshot)

    def test_retired_ai_snapshot_is_rejected_instead_of_silently_changing_behavior(self):
        crawl = self.crawl()
        current = FilterSettings()
        snapshot = snapshot_settings(crawl, current)
        snapshot["filter"]["mode"] = "ai"
        with self.assertRaisesRegex(ValueError, "已移除"):
            restore_settings(snapshot, crawl, current)
