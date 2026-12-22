"""运行错误修复：平台 limit 上限、浏览器读取 fallback、报告摘要清洗。"""
import unittest

from src.runtime import local_worker
from src.sources.page_fetch import concise_excerpt, extract_page


class LimitCapTests(unittest.TestCase):
    def spec(self, help_text):
        return {"command_options": [{"name": "limit", "help": help_text}]}

    def test_reads_limit_caps_from_help(self):
        self.assertEqual(local_worker._search_limit_cap(self.spec("Max results (max 25)")), 25)
        self.assertEqual(local_worker._search_limit_cap(self.spec("返回条数（默认 20，最多 50）")), 50)
        self.assertEqual(local_worker._search_limit_cap(self.spec("Max results (1-100)")), 100)
        self.assertEqual(local_worker._search_limit_cap(self.spec("Max results (max 1000)")), 100)
        self.assertEqual(local_worker._search_limit_cap(self.spec("Number of results (1-50)")), 50)
        self.assertEqual(local_worker._search_limit_cap(self.spec("结果数量 (1-30)")), 30)
        self.assertEqual(local_worker._search_limit_cap(self.spec("Number of suggestions (1-50)")), 50)
        self.assertEqual(local_worker._search_limit_cap(self.spec("Number of results")), 100)


class ExtractExcerptTests(unittest.TestCase):
    def test_meta_description_is_preferred_over_page_navigation(self):
        html = (b'<html><head><title>Delta Force</title>'
                b'<meta name="description" content="A tactical extraction shooter."></head>'
                b'<body><nav>Sign in Store Home Discovery Queue Wishlist</nav>'
                b'<p>' + b'Game details. ' * 30 + b'</p></body></html>')
        page = extract_page(html, "text/html; charset=utf-8", "https://store.steampowered.com/app/1")
        self.assertEqual(page["source_excerpt"], "A tactical extraction shooter.")

    def test_first_meaningful_paragraph_is_fallback(self):
        html = (b'<html><head><title>Story</title></head><body>'
                b'<nav>Sign in Store Home Discovery Queue Wishlist Points Shop</nav>'
                b'<p>A concise summary of the independent game development story.</p></body></html>')
        page = extract_page(html, "text/html", "https://example.org/a")
        self.assertEqual(page["source_excerpt"], "A concise summary of the independent game development story.")

    def test_concise_excerpt_strips_markdown_and_steam_nav_and_truncates(self):
        raw = "Sign in Store Home Discovery Queue Wishlist " + "All Games > Free To Play Games > Delta Force " + "detail " * 100
        cleaned = concise_excerpt(raw, 120)
        self.assertLessEqual(len(cleaned), 121)
        self.assertTrue(cleaned.startswith("All Games > Free To Play Games > Delta Force"))
        self.assertNotIn("![](", concise_excerpt("![](https://img.example/a.jpg) 一段有用摘要", 200))
        self.assertEqual(concise_excerpt("Sign in Store Home Discovery Queue Wishlist"), "")


class BrowserReadFallbackTests(unittest.IsolatedAsyncioTestCase):
    async def test_browser_read_failure_falls_back_to_http_page_fetch(self):
        from unittest.mock import patch, AsyncMock
        settings = local_worker.CrawlSettings.model_construct(timeout=2, max_response_bytes=1000000)
        with patch.object(local_worker, "validate_public_url"), \
             patch.object(local_worker, "_run_opencli", side_effect=local_worker.OpenCliError("detached_mid_command")), \
             patch.object(local_worker, "fetch_url_page", new=AsyncMock(return_value={
                 "title": "页面标题", "url": "https://example.org/a", "author": "",
                 "source_excerpt": "页面摘要", "content": "正文", "published_at": ""})):
            item = await local_worker.fetch_url("https://example.org/a", settings=settings,
                                                 authorized=["example search"])
        self.assertEqual(item["title"], "页面标题")
        self.assertEqual(item["source_excerpt"], "页面摘要")


class CrossSourceFieldMappingTests(unittest.IsolatedAsyncioTestCase):
    def test_platform_mappings_convert_to_local_item_fields(self):
        from config.crawl_settings import PlatformSource
        from src.sources.parse import parse_opencli

        cases = [
            ({"title": "独立游戏", "url": "https://www.bilibili.com/video/BV1", "desc": "B站真实简介", "author": "UP"},
             ("独立游戏", "B站真实简介")),
            ({"text": "一条推特正文", "bio": "作者简介", "url": "https://x.com/a/status/1", "author": "A"},
             ("一条推特正文", "一条推特正文")),
            ({"title": "Reddit 标题", "selftext": "Reddit 正文摘要", "url": "https://reddit.com/r/x/1"},
             ("Reddit 标题", "Reddit 正文摘要")),
            ({"content": "即刻正文", "url": "https://web.okjike.com/originalPost/1", "author": "A"},
             ("即刻正文", "即刻正文")),
            ({"label": "indie game", "description": "a game made by a small team", "url": "https://www.wikidata.org/wiki/Q1"},
             ("indie game", "a game made by a small team")),
            ({"name": "Delta Force", "summary": "Steam 游戏简介", "url": "https://store.steampowered.com/app/1"},
             ("Delta Force", "Steam 游戏简介")),
        ]
        sites = ("bilibili", "twitter", "reddit", "jike", "wikidata", "steam")
        for site, (row, (title, excerpt)) in zip(sites, cases, strict=True):
            source = PlatformSource(id=site, name=site, site=site, command="search", limit=1)
            item = local_worker._local_item_from_news(parse_opencli(source, {"ok": True, "data": [row]})[0])
            self.assertEqual(item["title"], title, row)
            self.assertEqual(item["source_excerpt"], excerpt, row)

    def test_browser_connection_error_detector(self):
        from src.devices.opencli import error_scope
        self.assertEqual(error_scope(local_worker.OpenCliError(
            "COMMAND_EXEC：Pre-navigation failed: Detached while handling command.")), "tab")
        self.assertEqual(error_scope(local_worker.OpenCliCommandUnavailable(
            "此命令需要已连接的浏览器扩展")), "bridge")
        self.assertEqual(error_scope(local_worker.OpenCliError(
            "COMMAND_EXEC：Xueqiu page request failed (network, CSP or timeout)")), "platform")

    async def test_browser_search_uses_persistent_site_session(self):
        from unittest.mock import patch
        import json
        spec = {"site": "bilibili", "name": "search", "access": "read", "browser": True,
                "positionals": [{"name": "keyword"}],
                "command_options": [{"name": "limit", "help": "Max results (max 100)"}]}
        payload = {"ok": True, "data": [{"title": "标题", "url": "https://example.org/a",
                                          "desc": "摘要"}]}
        with patch.object(local_worker, "_run_opencli",
                          side_effect=[json.dumps(spec), json.dumps(payload)]) as run:
            items = await local_worker.execute(None, ["bilibili search"],
                {"capability": "bilibili search", "query": "关键词", "limit": 100},
                login_status="public", bridge="connected")
        self.assertEqual(items[0]["source_excerpt"], "摘要")
        args = run.await_args.args[1:]
        self.assertIn("--site-session", args)
        self.assertEqual(args[args.index("--site-session") + 1], "persistent")
