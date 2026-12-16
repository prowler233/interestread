"""本机登录探测只同步枚举，执行前重新检查。"""
import json
import unittest
from unittest.mock import patch

from src import local_worker


class LocalLoginTests(unittest.IsolatedAsyncioTestCase):
    async def test_auth_status_and_read_only_fallback(self):
        data = [{"site": "a", "status": "logged-in", "identity": "private"},
                {"site": "b", "status": "not_logged_in"}, {"site": "c", "status": "unknown"}]
        spec = {"site": "d", "commands": [
            {"name": "top", "browser": False, "access": "read"},
            {"name": "search", "browser": True, "access": "read"},
        ]}
        expected = {"a hot": "logged_in", "b search": "not_logged_in", "c hot": "unknown",
                    "d top": "public", "d search": "unknown"}
        with patch.object(local_worker, "_run_opencli", side_effect=[
            json.dumps({"ok": True, "data": data}), json.dumps(spec)
        ]):
            self.assertEqual(await local_worker.login_states(None, list(expected)), expected)

    async def test_refuse_before_search_on_logout_or_probe_failure(self):
        for result in (json.dumps({"ok": True, "data": [{"site": "a", "status": "not_logged_in"}]}),
                       "invalid"):
            with patch.object(local_worker, "_run_opencli", return_value=result) as run:
                with self.assertRaisesRegex(ValueError, "登录状态不可用"):
                    await local_worker.execute(None, ["a search"], {"capability": "a search"})
                self.assertEqual(run.await_count, 1)
                self.assertEqual(run.await_args.args[1:3], ("auth", "status"))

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
