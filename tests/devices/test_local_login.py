"""本机登录探测只同步枚举，执行前重新检查。"""
import json
import unittest
from unittest.mock import patch

from src.runtime import local_worker
from src.sources.mapping import OPENCLI_MAPPINGS


class LocalLoginTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(patch.dict(OPENCLI_MAPPINGS, {
            "a": {"fields": {"title": "title", "url": "url"}},
        }))

    async def test_auth_status_and_read_only_fallback(self):
        data = [{"site": "a", "status": "logged-in", "identity": "private"},
                {"site": "b", "status": "not_logged_in"}, {"site": "c", "status": "unknown"}]
        public_spec = {"commands": [
            {"name": "top", "browser": False, "access": "read"},
            {"name": "search", "browser": True, "access": "read"},
        ]}
        expected = {"a hot": "logged_in", "b search": "not_logged_in", "c hot": "unknown",
                    "d top": "public", "d search": "unknown"}
        with patch.object(local_worker, "_run_opencli", side_effect=[
            json.dumps({"ok": True, "data": data}),
            json.dumps({"site": "b", **public_spec}),
            json.dumps({"site": "c", **public_spec}),
            json.dumps({"site": "d", **public_spec}),
        ]):
            self.assertEqual(await local_worker.login_states(None, list(expected)), expected)

    async def test_refuse_before_search_on_unknown_status_or_probe_failure(self):
        for result, calls in ((json.dumps({"ok": True, "data": [{"site": "a", "status": "unknown"}]}), 2),
                              ("invalid", 1)):
            with patch.object(local_worker, "_run_opencli", return_value=result) as run:
                with self.assertRaisesRegex(ValueError, "登录状态不可用"):
                    await local_worker.execute(None, ["a search"], {"capability": "a search"})
                self.assertEqual(run.await_count, calls)
                self.assertEqual(run.await_args_list[0].args[1:3], ("auth", "status"))

    async def test_discover_only_returns_mapped_read_only_search_commands(self):
        listing = json.dumps({"ok": True, "data": {"commands": [
            {"command": "bilibili search", "access": "read"},
            {"command": "notmapped search", "access": "read"},
            {"command": "bilibili hot", "access": "read"},
            {"command": "bilibili detail", "access": "write"},
        ], "nextOffset": None}})
        with patch.object(local_worker, "_run_opencli", return_value=listing):
            self.assertEqual(await local_worker.discover(None), ["bilibili search"])

    async def test_signed_out_can_search_until_the_platform_requires_login(self):
        task = {"capability": "a search", "query": "关键词", "limit": 5}
        spec = {"site": "a", "name": "search", "access": "read", "browser": True,
                "positionals": [{"name": "keyword"}]}
        for result in (
            {"ok": True, "data": [{"title": "访客可见的信息", "url": "https://example.org/a"}]},
            {"ok": False, "error": "login required"},
        ):
            with patch.object(local_worker, "_run_opencli", side_effect=[json.dumps(spec), json.dumps(result)]) as run:
                if result["ok"]:
                    items = await local_worker.execute(None, ["a search"], task,
                                                       login_status="not_logged_in", bridge="connected")
                    self.assertEqual(items[0]["title"], "访客可见的信息")
                else:
                    with self.assertRaises(local_worker.OpenCliAuthError):
                        await local_worker.execute(None, ["a search"], task,
                                                   login_status="not_logged_in", bridge="connected")
                self.assertEqual(run.await_args.args[1:], ("a", "search", "关键词", "--site-session", "persistent", "-f", "json"))

    async def test_local_http_collect_retries_timeout_with_bounded_attempt_timeout(self):
        from config.crawl_settings import CrawlSettings, RAJSource
        source = RAJSource(id="wire", name="Wire", url="https://wire.example/feed")
        descriptor = {"kind": "feed", "source": source.model_dump(mode="json"),
                      "url": str(source.url), "limit": source.limit}
        settings = CrawlSettings.model_construct(
            timeout=20, retries=1, max_response_bytes=100_000,
            user_agent="test", local_collect_timeout=10)
        rss = (b"<rss version='2.0'><channel><title>t</title><item>"
               b"<title>One</title><link>https://wire.example/one</link>"
               b"</item></channel></rss>")
        calls = []
        async def flaky(url, **kwargs):
            calls.append(kwargs["timeout"])
            if len(calls) == 1:
                raise TimeoutError()
            return rss, url, "application/rss+xml"
        with patch.object(local_worker, "fetch_http_resource", side_effect=flaky):
            items = await local_worker.collect_http_source(settings, descriptor)
        self.assertEqual(len(calls), 2)
        self.assertTrue(all(0 < timeout <= settings.timeout for timeout in calls))
        self.assertEqual(items[0]["title"], "One")

    def test_unknown_login_and_unmapped_search_sources_are_not_usable(self):
        from src.db.database import now
        from src.sources.feeds import is_opencli_search_capability, usable_keys

        stamp = now()
        device = {
            "capabilities": ["bilibili search", "hackernews search", "jike search", "reddit search",
                             "ctrip search", "notmapped search"],
            "login_status": {"_bridge": "connected", "bilibili search": "logged_in",
                             "hackernews search": "public", "jike search": "unknown",
                             "reddit search": "unknown", "ctrip search": "public",
                             "notmapped search": "public"},
            "connection_diagnostics": {"current": {}},
            "seen_at": stamp, "checked_at": stamp,
        }
        self.assertEqual(usable_keys(device), {"bilibili search", "hackernews search", "ctrip search"})
        self.assertTrue(is_opencli_search_capability("bilibili search"))
        self.assertTrue(is_opencli_search_capability("ctrip search"))
        self.assertFalse(is_opencli_search_capability("notmapped search"))
        self.assertFalse(is_opencli_search_capability("bilibili hot"))


class ConnectionDiagnosticTests(unittest.IsolatedAsyncioTestCase):
    async def test_extension_disconnect_has_safe_reason(self):
        errors = {}
        with patch.object(local_worker, "_run_opencli", return_value=json.dumps({
            "ok": True, "data": {"daemonRunning": True, "extensionConnected": False,
                                   "identity": "private"}})):
            self.assertEqual(await local_worker.bridge_status(None, errors), "disconnected")
        self.assertEqual(errors, {"bridge": "extension_disconnected"})

    async def test_timeout_does_not_upload_exception_text(self):
        errors = {}
        with patch.object(local_worker, "_run_opencli", side_effect=TimeoutError("secret-cookie")):
            states = await local_worker.login_states(None, ["a search"], errors=errors)
        self.assertEqual(states, {"a search": "error"})
        self.assertEqual(errors, {"auth": "timeout"})

    async def test_explicit_logged_in_survives_separate_bridge_failure(self):
        errors = {}
        with patch.object(local_worker, "_run_opencli", return_value=json.dumps({
            "ok": True, "data": [{"site": "a", "status": "logged_in"}]})):
            states = await local_worker.login_states(None, ["a search"], errors=errors)
        self.assertEqual(states, {"a search": "logged_in"})
        self.assertEqual(errors, {})
