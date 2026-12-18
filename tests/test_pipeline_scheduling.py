"""验证管道在途高低水位、小标题配额和关键词轮询分页/缓存。"""
import asyncio
import unittest
from uuid import uuid4

from config.filter_settings import FilterSettings
from src.news.collect import CollectionCoordinator
from src.service.workflow.scheduling import (
    InflightTracker, PollingController, distribute_quotas, keyword_paging, polling_limits,
    section_specs,
)


def topic_settings(target_keywords_counts):
    sections = []
    for index, count in enumerate(target_keywords_counts):
        sections.append({"id": str(uuid4()), "title": f"小标题{index}",
                         "keywords": [f"词{index}-{j}" for j in range(count)]})
    return FilterSettings(keyword={"topics": [{"id": str(uuid4()), "title": "主题",
                                               "sections": sections}]})


class SchedulingUnitTests(unittest.IsolatedAsyncioTestCase):
    async def test_dynamic_inflight_watermarks_pause_high_and_resume_low(self):
        tracker = InflightTracker(50)
        self.assertEqual((tracker.high, tracker.low), (150, 75))
        for token in range(149):
            tracker.set_stage(token, "waiting_parse")
        self.assertFalse(tracker.paused)
        tracker.set_stage(149, "parsing")
        self.assertTrue(tracker.paused)
        waiter = asyncio.create_task(tracker.wait_allowed())
        await asyncio.sleep(0)
        self.assertFalse(waiter.done())
        for token in range(74):
            tracker.finish(token)
        self.assertTrue(tracker.paused)
        tracker.finish(74)
        self.assertFalse(tracker.paused)
        await asyncio.wait_for(waiter, 1)
        snapshot = tracker.snapshot()
        self.assertEqual(snapshot["inflight"], 75)
        self.assertEqual(snapshot["inflight_high"], 150)
        self.assertEqual(snapshot["inflight_low"], 75)
        self.assertEqual(sum(snapshot["inflight_stages"].values()), 75)

        odd = InflightTracker(3)
        self.assertEqual((odd.high, odd.low), (9, 4))  # 3 * 1.5 -> floor 4
        unlimited = InflightTracker(None)
        self.assertIsNone(unlimited.high)
        await unlimited.wait_allowed()

    def test_section_quotas_and_keyword_limits_are_derived_from_target(self):
        settings = topic_settings([6, 6, 6, 5])
        sections = section_specs(settings)
        quotas = distribute_quotas(50, sections)
        self.assertEqual(list(quotas.values()), [13, 13, 12, 12])
        self.assertEqual(sum(quotas.values()), 50)
        self.assertEqual(distribute_quotas(2, sections), {"主题 / 小标题0": 1, "主题 / 小标题1": 1,
                                                          "主题 / 小标题2": 0, "主题 / 小标题3": 0})
        # m = ceil(小标题配额 / 关键词数) 只限最终有效入库；每页固定 5 条。
        # 例如配额 90、6 个关键词 → m=15、预计 n=3 页；n 只是预计，不是原始条数上限。
        self.assertEqual(keyword_paging(90, 6), (15, 3, 5))
        self.assertEqual(polling_limits(90, 6), (15, 3))
        self.assertEqual(keyword_paging(13, 6), (3, 1, 5))
        self.assertEqual(keyword_paging(30, 3), (10, 2, 5))
        controller = PollingController(settings, target=360)  # 每个小标题配额 90
        for index, section in enumerate(sections[:3]):
            self.assertEqual(controller.limits[section.key]["m"], 15)
            self.assertEqual(controller.limits[section.key]["page_size"], 5)
            self.assertEqual(controller.limits[section.key]["n"], 3)
        self.assertEqual(controller.limits[sections[3].key]["m"], 18)  # 90 / 5 个关键词
        self.assertEqual(controller.limits[sections[3].key]["page_size"], 5)
        self.assertEqual(controller.limits[sections[3].key]["n"], 4)
        small = PollingController(settings, target=50)
        self.assertEqual(small.limits[sections[0].key]["m"], 3)
        self.assertEqual(small.limits[sections[0].key]["n"], 1)
        self.assertNotEqual(small.limits[sections[0].key]["m"], controller.limits[sections[0].key]["m"])

    def test_polling_rotates_one_keyword_per_section_until_source_exhausted(self):
        settings = topic_settings([3, 2])
        controller = PollingController(settings, target=20, per_keyword_limit=15, page_size=5)
        sections = controller.sections
        coordinator = CollectionCoordinator(20, final_filter=True, tag_limits=controller.tag_limits)
        sequence = []
        for _ in range(6):
            jobs = controller.plan_source("src", coordinator)
            sequence.append([job["keyword"] for job in jobs])
            for job in jobs:
                controller.commit_query("src", job)
        k0, k1 = sections[0].keywords, sections[1].keywords
        self.assertEqual(sequence, [[k0[0], k1[0]], [k0[1], k1[1]], [k0[2], k1[0]],
                                    [k0[0], k1[1]], [k0[1], k1[0]], [k0[2], k1[1]]])
        self.assertTrue(all(len(job) == 2 for job in sequence))
        # 没有有效配额/来源耗尽信号时就继续轮询，不会因为“预计 n 页”就停。
        jobs = controller.plan_source("src", coordinator)
        self.assertEqual([job["keyword"] for job in jobs], [k0[0], k1[0]])
        # 逐个来源关键词来源耗尽后才停止。
        for keyword in k0:
            controller.exhaust_keyword("src", sections[0], keyword)
        for keyword in k1:
            controller.exhaust_keyword("src", sections[1], keyword)
        self.assertEqual(controller.plan_source("src", coordinator), [])

    def test_section_quota_and_keyword_kept_cap_stop_collection(self):
        settings = topic_settings([3, 2])
        controller = PollingController(settings, target=4, per_keyword_limit=1, page_size=1)
        s0, s1 = controller.sections
        self.assertEqual(controller.limits[s0.key]["m"], 1)
        coordinator = CollectionCoordinator(4, final_filter=True, tag_limits=controller.tag_limits)
        coordinator.keyword_kept[coordinator.keyword_key("src", s0.keywords[0])] = 1
        jobs = controller.plan_source("src", coordinator)
        self.assertEqual(jobs[0]["keyword"], s0.keywords[1])
        coordinator.tag_kept[s0.label] = controller.tag_limits[s0.label]
        jobs = controller.plan_source("src", coordinator)
        self.assertEqual([job["section"].label for job in jobs], [s1.label])
        url = "https://example.org/one"
        self.assertEqual(coordinator.keep(url, "src", [s1.label]), [s1.label])
        coordinator.tag_kept[s1.label] = controller.tag_limits[s1.label]
        self.assertEqual(coordinator.keep("https://example.org/two", "src", [s1.label]), [])

    def test_page_cursor_and_keyword_source_limit(self):
        settings = topic_settings([3])
        controller = PollingController(settings, target=20)
        coordinator = CollectionCoordinator(20, final_filter=True, tag_limits=controller.tag_limits)
        section = controller.sections[0]
        self.assertEqual(controller.limits[section.key]["m"], 7)  # ceil(20 / 3 个关键词)
        self.assertEqual(controller.page_cursor(section.key, 0),
                         {"page": 0, "page_size": 5, "limit": 100})
        self.assertEqual(controller.page_cursor(section.key, 1)["page"], 1)
        self.assertEqual(controller.page_cursor(section.key, 0, fallback_limit=30)["limit"], 30)
        keyword = section.keywords[0]
        self.assertEqual(coordinator.keep("https://example.org/a", "src", [section.label],
                                          keyword=keyword, keyword_limit=1), [section.label])
        self.assertEqual(coordinator.keep("https://example.org/b", "src", [section.label],
                                          keyword=keyword, keyword_limit=1), [])
        self.assertEqual(coordinator.keep("https://example.org/c", "src", [section.label],
                                          keyword=section.keywords[1], keyword_limit=1), [section.label])

    def test_polling_state_survives_export_import(self):
        settings = topic_settings([2, 2])
        first = PollingController(settings, target=10)
        coordinator = CollectionCoordinator(10, final_filter=True, tag_limits=first.tag_limits)
        job = first.plan_source("src", coordinator)[0]
        first.commit_query("src", job)
        imported = PollingController(settings, target=10, state=first.export_state())
        coordinator2 = CollectionCoordinator(10, final_filter=True, tag_limits=imported.tag_limits)
        next_job = imported.plan_source("src", coordinator2)[0]
        self.assertEqual(next_job["keyword"], first.sections[0].keywords[1])
        self.assertEqual(next_job["round"], 0)


def sequence_count(sequence, keyword):
    return sum(keyword in round_keywords for round_keywords in sequence)


class PollingSourceIntegrationTests(unittest.IsolatedAsyncioTestCase):
    def _source(self):
        from config.crawl_settings import PlatformSource
        return PlatformSource(id="src", name="Src", site="example", command="search",
                              args=["{query}"], fields={"title": "title", "url": "url"},
                              limit=15, max_limit=100)

    async def test_paginated_source_fetches_5_per_round_with_native_cursor(self):
        from unittest.mock import patch
        from src.news.collect import _CollectedSource, _collect_polling_source, CollectionSourceResult
        from src.news.parse import NewsItem

        settings = topic_settings([1])
        controller = PollingController(settings, target=15, page_size=5, per_keyword_limit=15,
                                       run_id="run")
        coordinator = CollectionCoordinator(15, final_filter=True, tag_limits=controller.tag_limits)
        section = controller.sections[0]
        calls = []

        async def fake_collect(client, crawl, source, lock, on_error=None, *, query_tags=(), **kwargs):
            cursor = kwargs["cursor"]
            calls.append((source.query, source.limit, cursor.copy()))
            start = cursor["page"] * cursor["page_size"]
            items = [NewsItem(channel="opencli", source=source.id, title=f"{source.query} {i}",
                              url=f"https://example.org/{start + i}", source_excerpt="摘要",
                              search_query=source.query, search_tags=query_tags)
                     for i in range(cursor["page_size"])]
            summary = CollectionSourceResult(source_id=source.id, channel="opencli", status="success",
                                             raw_count=len(items), valid_count=len(items),
                                             skipped_count=0, skip_reasons={})
            return _CollectedSource(items=items, summary=summary, failure=None)

        emitted = []

        async def emit(items):
            for item in items:
                emitted.append(item.url)
                coordinator.keep(str(item.url), item.source, [section.label],
                                 keyword=item.search_query, keyword_limit=controller.keyword_limit(item))

        with patch("src.news.collect._collect_source", side_effect=fake_collect):
            result = await _collect_polling_source(None, None, self._source(), asyncio.Lock(),
                                                   controller, coordinator, emit=emit)
        self.assertEqual([cursor["page"] for _, _, cursor in calls], [0, 1, 2])
        self.assertEqual([limit for _, limit, _ in calls], [100, 100, 100])
        self.assertEqual(len(emitted), 15)
        self.assertEqual(coordinator.tag_kept[section.label], 15)
        self.assertEqual(result.summary.status, "success")

    async def test_non_paginated_source_fetches_15_once_caches_and_serves_3_pages(self):
        from unittest.mock import patch
        from src.news.collect import _CollectedSource, _collect_polling_source, CollectionSourceResult
        from src.news.parse import NewsItem

        settings = topic_settings([1])
        controller = PollingController(settings, target=15, page_size=5, per_keyword_limit=15,
                                       run_id="run-cache")
        coordinator = CollectionCoordinator(15, final_filter=True, tag_limits=controller.tag_limits)
        section = controller.sections[0]
        calls = []
        cache = {}

        async def fake_save(run_id, source_id, keyword, items):
            cache[(run_id, source_id, keyword)] = [i.model_dump(mode="json") for i in items]
            return True

        async def fake_load(run_id, source_id, keyword):
            return cache.get((run_id, source_id, keyword))

        async def fake_clear(run_id, source_id, keyword):
            cache.pop((run_id, source_id, keyword), None)

        async def fake_collect(client, crawl, source, lock, on_error=None, *, query_tags=(), **kwargs):
            cursor = kwargs["cursor"]
            calls.append(cursor.copy())
            assert cursor["page"] == 0
            items = [NewsItem(channel="opencli", source=source.id, title=f"{source.query} {i}",
                              url=f"https://example.org/full/{i}", source_excerpt="摘要",
                              search_query=source.query, search_tags=query_tags)
                     for i in range(15)]
            summary = CollectionSourceResult(source_id=source.id, channel="opencli", status="success",
                                             raw_count=15, valid_count=15, skipped_count=0, skip_reasons={})
            return _CollectedSource(items=items, summary=summary, failure=None, pagination=False)

        emitted = []

        async def emit(items):
            for item in items:
                emitted.append(item.url)
                coordinator.keep(str(item.url), item.source, [section.label],
                                 keyword=item.search_query, keyword_limit=controller.keyword_limit(item))

        with patch("src.news.collect._collect_source", side_effect=fake_collect), \
             patch("src.service.workflow.scheduling.save_keyword_results", side_effect=fake_save), \
             patch("src.service.workflow.scheduling.load_cached_keyword_results", side_effect=fake_load), \
             patch("src.service.workflow.scheduling.clear_cached_keyword_results", side_effect=fake_clear):
            result = await _collect_polling_source(None, None, self._source(), asyncio.Lock(),
                                                   controller, coordinator, emit=emit)
        # 只搜索一次；15 条从 Redis 缓存分 3 轮、每轮 5 条消费。
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(emitted), 15)
        self.assertEqual(len(set(emitted)), 15)
        self.assertEqual(cache, {})
        self.assertEqual(coordinator.tag_kept[section.label], 15)
        self.assertEqual(result.summary.valid_count, 15)


    async def test_non_paginated_metadata_with_single_page_cap_does_not_request_next_page(self):
        from unittest.mock import patch
        from src.news.collect import _CollectedSource, _collect_polling_source, CollectionSourceResult
        from src.news.parse import NewsItem

        settings = topic_settings([1])
        controller = PollingController(settings, target=3, run_id="run-small")
        coordinator = CollectionCoordinator(3, final_filter=True, tag_limits=controller.tag_limits)
        section = controller.sections[0]
        self.assertEqual(controller.limits[section.key]["page_size"], 5)
        calls = []
        cache = {}

        async def fake_save(run_id, source_id, keyword, items):
            cache[keyword] = list(items)
            return True

        async def fake_load(run_id, source_id, keyword):
            return [i.model_dump(mode="json") for i in cache[keyword]] if keyword in cache else None

        async def fake_clear(run_id, source_id, keyword):
            cache.pop(keyword, None)

        async def fake_collect(client, crawl, source, lock, on_error=None, *, query_tags=(), **kwargs):
            calls.append(kwargs["cursor"])
            items = [NewsItem(channel="opencli", source=source.id, title=f"{source.query} {i}",
                              url=f"https://example.org/small/{i}", source_excerpt="摘要",
                              search_query=source.query, search_tags=query_tags)
                     for i in range(3)]
            summary = CollectionSourceResult(source_id=source.id, channel="opencli", status="success",
                                             raw_count=3, valid_count=3, skipped_count=0, skip_reasons={})
            return _CollectedSource(items=items, summary=summary, failure=None, pagination=False)

        async def emit(items):
            for item in items:
                coordinator.keep(str(item.url), item.source, [section.label],
                                 keyword=item.search_query, keyword_limit=controller.keyword_limit(item))

        with patch("src.news.collect._collect_source", side_effect=fake_collect), \
             patch("src.service.workflow.scheduling.save_keyword_results", side_effect=fake_save), \
             patch("src.service.workflow.scheduling.load_cached_keyword_results", side_effect=fake_load), \
             patch("src.service.workflow.scheduling.clear_cached_keyword_results", side_effect=fake_clear):
            result = await _collect_polling_source(None, None, self._source(), asyncio.Lock(),
                                                   controller, coordinator, emit=emit)
        self.assertEqual(len(calls), 1)
        self.assertEqual(coordinator.tag_kept[section.label], 3)
        self.assertEqual(cache, {})
        self.assertEqual(result.summary.valid_count, 3)


    async def test_paginated_source_keeps_paging_beyond_expected_n_until_valid_quota(self):
        from unittest.mock import patch
        from src.news.collect import _CollectedSource, _collect_polling_source, CollectionSourceResult
        from src.news.parse import NewsItem

        settings = topic_settings([1])
        controller = PollingController(settings, target=2, run_id="run-valid-quota")
        coordinator = CollectionCoordinator(2, final_filter=True, tag_limits=controller.tag_limits)
        section = controller.sections[0]
        self.assertEqual(controller.limits[section.key]["m"], 2)
        # 理想比例下 m=2、p=5，预计 1 页；第一页有 5 条原始但只有 1 条最终有效，必须继续翻第二页。
        self.assertEqual(controller.limits[section.key]["n"], 1)
        pages = []

        async def fake_collect(client, crawl, source, lock, on_error=None, *, query_tags=(), **kwargs):
            cursor = kwargs["cursor"]
            page = cursor["page"]; pages.append(page)
            items = [NewsItem(channel="opencli", source=source.id, title=f"{source.query} {page}-{i}",
                              url=f"https://example.org/valid/{page}/{i}", source_excerpt="摘要",
                              search_query=source.query, search_tags=query_tags)
                     for i in range(cursor["page_size"])]
            summary = CollectionSourceResult(source_id=source.id, channel="opencli", status="success",
                                             raw_count=len(items), valid_count=len(items),
                                             skipped_count=0, skip_reasons={})
            return _CollectedSource(items=items, summary=summary, failure=None, pagination=True)

        async def emit(items):
            for item in items:
                # 仅本页第一条通过最终语义筛选并入库，其余为被筛掉的原始候选。
                if str(item.url).endswith("/0"):
                    coordinator.keep(str(item.url), item.source, [section.label],
                                     keyword=item.search_query, keyword_limit=controller.keyword_limit(item))

        with patch("src.news.collect._collect_source", side_effect=fake_collect):
            await _collect_polling_source(None, None, self._source(), asyncio.Lock(),
                                          controller, coordinator, emit=emit)
        self.assertEqual(pages, [0, 1])
        self.assertEqual(coordinator.keyword_kept[coordinator.keyword_key("src", section.keywords[0])], 2)
        self.assertFalse(controller.keyword_available("src", section, section.keywords[0], coordinator))

    async def test_non_paginated_cache_continues_to_next_cached_chunk_until_valid_quota(self):
        from unittest.mock import patch
        from src.news.collect import _CollectedSource, _collect_polling_source, CollectionSourceResult
        from src.news.parse import NewsItem

        settings = topic_settings([1])
        controller = PollingController(settings, target=2, run_id="run-cache-valid")
        coordinator = CollectionCoordinator(2, final_filter=True, tag_limits=controller.tag_limits)
        section = controller.sections[0]
        calls = []
        cache = {}

        async def fake_save(run_id, source_id, keyword, items):
            cache[keyword] = [i.model_dump(mode="json") for i in items]
            return True

        async def fake_load(run_id, source_id, keyword):
            return cache.get(keyword)

        async def fake_clear(run_id, source_id, keyword):
            cache.pop(keyword, None)

        async def fake_collect(client, crawl, source, lock, on_error=None, *, query_tags=(), **kwargs):
            calls.append(kwargs["cursor"].copy())
            items = [NewsItem(channel="opencli", source=source.id, title=f"{source.query} item {i}",
                              url=f"https://example.org/cache-valid/{i}", source_excerpt="摘要",
                              search_query=source.query, search_tags=query_tags)
                     for i in range(10)]
            summary = CollectionSourceResult(source_id=source.id, channel="opencli", status="success",
                                             raw_count=10, valid_count=10, skipped_count=0, skip_reasons={})
            return _CollectedSource(items=items, summary=summary, failure=None, pagination=False)

        async def emit(items):
            for item in items:
                if str(item.url).endswith(("/0", "/5")):
                    coordinator.keep(str(item.url), item.source, [section.label],
                                     keyword=item.search_query, keyword_limit=controller.keyword_limit(item))

        with patch("src.news.collect._collect_source", side_effect=fake_collect), \
             patch("src.service.workflow.scheduling.save_keyword_results", side_effect=fake_save), \
             patch("src.service.workflow.scheduling.load_cached_keyword_results", side_effect=fake_load), \
             patch("src.service.workflow.scheduling.clear_cached_keyword_results", side_effect=fake_clear):
            await _collect_polling_source(None, None, self._source(), asyncio.Lock(),
                                          controller, coordinator, emit=emit)
        self.assertEqual(len(calls), 1)  # 只搜索一次，第二页来自 Redis 缓存
        self.assertEqual(cache, {})  # 第二块缓存消费完，达到有效配额并清理
        self.assertEqual(coordinator.keyword_kept[coordinator.keyword_key("src", section.keywords[0])], 2)
