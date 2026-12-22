"""各渠道统一转换；静态来源与本机 OpenCLI 共用映射。"""
import json
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

from config.crawl_settings import CrawlSettings, NewsNowSource, PlatformSource, RAJSource
from src.runtime import local_worker
from src.news.models import NewsItem
from src.sources.errors import OpenCliCommandUnavailable
from src.sources.parse import ParseStats, parse_feed, parse_newsnow, parse_opencli


class SourceMappingTests(unittest.TestCase):
    def test_every_mapped_platform_produces_title_and_url(self):
        from src.sources.mapping import OPENCLI_MAPPINGS

        for site, mapping in OPENCLI_MAPPINGS.items():
            with self.subTest(site=site):
                row = {}
                for field, column in mapping["fields"].items():
                    row[column] = {
                        "title": "Test title", "url": "https://example.org/a", "id": "item-1",
                        "rank": "1", "published_at": "2026-01-01T00:00:00Z",
                    }.get(field, "Detail text")
                source = PlatformSource(id=site, name=site, site=site, command="search")
                items = parse_opencli(source, {"ok": True, "data": [row]})
                self.assertEqual(len(items), 1)
                self.assertTrue(items[0].title)
                self.assertTrue(str(items[0].url).startswith("https://"))

    def test_newsnow_xml_and_json_feed_return_the_same_model(self):
        news = parse_newsnow(NewsNowSource(id="hot", name="Hot"), {
            "status": "success", "items": [{"id": 1, "title": "Title", "url": "https://example.org/a",
                                             "extra": {"hover": "Excerpt"}}]})[0]
        source = RAJSource(id="feed", name="Feed", url="https://example.org/feed")
        xml = parse_feed(source, b'<rss version="2.0"><channel><title>Feed</title><item>'
                         b'<title>Title</title><link>/a</link><description>Excerpt</description>'
                         b'</item></channel></rss>', str(source.url))[0]
        feed = parse_feed(source, json.dumps({"version": "https://jsonfeed.org/version/1.1", "items": [
            {"id": "1", "title": "Title", "url": "/a", "summary": "Excerpt", "content_text": "Body"}
        ]}).encode(), str(source.url))[0]
        for item in (news, xml, feed):
            self.assertIs(type(item), NewsItem)
            self.assertEqual((item.title, item.source_excerpt, str(item.url)),
                             ("Title", "Excerpt", "https://example.org/a"))
        self.assertEqual(news.rank, 1)
        self.assertEqual(feed.content, "Body")

    def test_each_platform_has_its_own_mapping(self):
        cases = [
            ("github-trending", "repos", {"repo": "org/project", "description": "Project"},
             ("org/project", "Project", "")),
            ("reddit", "subreddit", {"title": "Post", "selftext": "Post body", "created_utc": 1700000000},
             ("Post", "Post body", "Post body")),
            ("twitter", "search", {"text": "Tweet body", "bio": "User biography"},
             ("Tweet body", "Tweet body", "Tweet body")),
            ("steam", "search", {"name": "Result", "summary": "Summary"}, ("Result", "Summary", "")),
        ]
        for site, command, row, expected in cases:
            with self.subTest(site=site):
                source = PlatformSource(id=site, name=site, site=site, command=command)
                item = parse_opencli(source, {"ok": True, "data": [
                    {"url": "https://example.org/a", **row}]})[0]
                self.assertEqual((item.title, item.source_excerpt, item.content), expected)
                if site in ("reddit", "twitter"):
                    self.assertEqual(item.version_summary, item.content)

    def test_same_platform_commands_share_one_mapping_without_guessing_other_columns(self):
        payload = {"ok": True, "data": [{"title": "Post", "url": "https://example.org/a",
                    "selftext": "Post body", "description": "Unrelated", "snippet": "Other"}]}
        for command in ("search", "subreddit", "top"):
            source = PlatformSource(id="reddit", name="Reddit", site="reddit", command=command)
            item = parse_opencli(source, payload)[0]
            self.assertEqual(item.source_excerpt, "Post body")
        payload["data"][0].pop("selftext")
        item = parse_opencli(source, payload)[0]
        self.assertEqual(item.source_excerpt, "")

    def test_unconfigured_platform_fails_explicitly_instead_of_guessing_fields(self):
        source = PlatformSource(id="unknown", name="Unknown", site="unknown", command="search")
        with self.assertRaisesRegex(OpenCliCommandUnavailable, "尚未配置字段映射"):
            parse_opencli(source, {"ok": True, "data": [
                {"title": "Post", "url": "https://example.org/a", "description": "Summary"}]})

    def test_hackernews_fallback_and_custom_mapping_preserve_identifiers(self):
        source = PlatformSource(id="hn", name="HN", site="hackernews", command="top")
        item = parse_opencli(source, {"ok": True, "data": [{"id": "a/b?c", "title": "Post"}]})[0]
        self.assertEqual(str(item.url), "https://news.ycombinator.com/item?id=a%2Fb%3Fc")
        source = PlatformSource(id="custom", name="Custom", site="custom", command="list",
                                fields={"title": "headline", "id": "key", "rank": "order"},
                                url_template="https://example.org/{id}", title_limit=4)
        item = parse_opencli(source, {"ok": True, "data": [
            {"headline": "Chosen title", "title": "Other", "key": 42, "order": 3}]})[0]
        self.assertEqual((item.title, item.source_item_id, item.rank, str(item.url)),
                         ("Chos", "42", 3, "https://example.org/42"))

    def test_explicit_mapping_does_not_guess_an_alternative_url(self):
        source = PlatformSource(id="custom", name="Custom", site="custom", command="list",
                                fields={"title": "headline", "url": "permalink"})
        stats = ParseStats()
        with self.assertLogs("src.sources.parse", level="WARNING"):
            items = parse_opencli(source, {"ok": True, "data": [
                {"headline": "Post", "url": "https://example.org/unrelated"}]}, stats=stats)
        self.assertEqual(items, [])
        self.assertEqual(stats.skip_reasons["invalid_url"], 1)

    def test_example_config_keeps_newsnow_and_feeds_without_static_opencli_sources(self):
        root = Path(__file__).resolve().parents[2]
        settings = CrawlSettings.load(root / "config" / "crawl.example.yaml")
        self.assertEqual(len(settings.newsnow.sources), 47)
        self.assertEqual(len(settings.RAJ.feeds), 8)
        self.assertEqual(settings.platforms.sources, [])
        self.assertTrue(settings.platforms.enabled)


class LocalSourceMappingTests(unittest.IsolatedAsyncioTestCase):
    async def test_dynamic_and_static_opencli_preserve_the_same_metadata(self):
        row = {"id": 42, "title": "Post", "selftext": "Body", "author": "Writer",
               "url": "https://example.org/a", "created_utc": 1700000000000, "rank": 3,
               "source_updated_at": "2026-01-01T00:00:00Z",
               "search_query": "untrusted", "search_tags": ["untrusted"]}
        payload = {"ok": True, "data": [row]}
        spec = {"site": "reddit", "name": "search", "access": "read", "browser": False,
                "positionals": [{"name": "keyword"}], "command_options": []}
        with patch.object(local_worker, "_run_opencli", return_value=json.dumps(payload)):
            result = await local_worker.execute(None, ["reddit search"], {
                "capability": "reddit search", "query": "topic", "limit": 5,
            }, login_status="public", specs={"reddit search": spec})
        item = parse_opencli(PlatformSource(id="reddit", name="Reddit", site="reddit", command="search"),
                             payload)[0]
        expected = local_worker._local_item_from_news(item)
        for field in expected.keys() - {"observed_at"}:
            self.assertEqual(result[0][field], expected[field], field)
        self.assertEqual(result[0]["rank"], 3)
        self.assertEqual(result[0]["source_item_id"], "42")
        self.assertEqual(item.published_at, datetime.fromtimestamp(1700000000, UTC))
        self.assertIsNone(item.search_query)
        self.assertEqual(item.search_tags, [])


if __name__ == "__main__":
    unittest.main()
