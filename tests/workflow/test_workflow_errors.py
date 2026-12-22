"""Workflow 来源失败穿过设备回传、检查点、SQL 和摘要后仍可解释。"""
import unittest
from uuid import uuid4

from config.crawl_settings import RAJSource
from src.contracts.errors import ErrorCode, classify_failure, source_failure_code
from src.sources.collect import CollectionFailure
from src.sources.errors import SourceFormatError
from src.sources.parse import parse_feed
from src.devices.service import _platform_result, _validate_http_collect_result
from src.runtime.worker import execute_run
from src.tasks.runs import get_run_record, workflow_progress
from src.tasks.failures import ProcessingError, save_run_failure
import tests.workflow.test_local_collection_streaming as fixtures


class SourceErrorTests(unittest.TestCase):
    def test_source_statuses_are_distinct_from_model_and_application_errors(self):
        for status, code in ((404, ErrorCode.SOURCE_GONE), (410, ErrorCode.SOURCE_GONE),
                             (403, ErrorCode.SOURCE_ACCESS), (401, ErrorCode.SOURCE_ACCESS),
                             (429, ErrorCode.SOURCE_RATE_LIMIT), (503, ErrorCode.SOURCE_UNAVAILABLE)):
            with self.subTest(status=status):
                self.assertEqual(classify_failure("HTTPStatusError", "fetch", status), code)
        self.assertEqual(classify_failure("ConnectError", "fetch"), ErrorCode.SOURCE_NETWORK)
        self.assertEqual(classify_failure("ReadTimeout", "fetch"), ErrorCode.TIMEOUT)
        self.assertEqual(classify_failure("OpenCliError", "fetch", provider_code="FORBIDDEN"), ErrorCode.SOURCE_ACCESS)
        self.assertEqual(classify_failure("OpenCliError", "fetch", provider_code="RATE_LIMITED"), ErrorCode.SOURCE_RATE_LIMIT)
        self.assertEqual(source_failure_code(ErrorCode.MODEL_PAYMENT), ErrorCode.SOURCE_UNAVAILABLE)
        self.assertEqual(source_failure_code("private-provider-text"), ErrorCode.SOURCE_UNAVAILABLE)

    def test_invalid_feed_is_distinct_from_a_valid_empty_feed(self):
        source = RAJSource(id="test", name="Test", url="https://example.org/feed")
        with self.assertRaises(SourceFormatError):
            parse_feed(source, b"<html><body>Login required</body></html>", str(source.url))
        self.assertEqual(parse_feed(source, b'<?xml version="1.0"?><rss version="2.0"><channel><title>Empty</title><link>https://example.org</link><description>empty</description></channel></rss>', str(source.url)), [])

    def test_checkpoint_round_trip_preserves_safe_failure_and_stop_decision(self):
        from src.tasks.failures import business_record
        failure = CollectionFailure(source_id="wire", channel="feed", stage="fetch", attempts=1,
                                    error_code=ErrorCode.SOURCE_GONE, reason="private upstream response")
        data = business_record(failure.model_dump(mode="json"), "a" * 32)
        restored = CollectionFailure.model_validate(data)
        self.assertEqual(restored.error.code, ErrorCode.SOURCE_GONE)
        self.assertTrue(restored.stop_source)
        self.assertNotIn("private upstream response", str(data))

    def test_device_connection_is_not_misreported_as_a_missing_command(self):
        with self.assertRaises(Exception) as captured:
            _platform_result({"ok": False, "failure_code": "source_stopped", "error_code": ErrorCode.DEVICE_OFFLINE})
        self.assertEqual(type(captured.exception).__name__, "OpenCliConnectionUnavailable")
        with self.assertRaises(Exception) as captured:
            _validate_http_collect_result({"ok": False, "failure_code": "timeout"})
        self.assertEqual(captured.exception.error_code, ErrorCode.TIMEOUT)


class WorkflowSourceErrors(fixtures.LocalStreamingFixture):
    async def test_live_error_preview_is_bounded_and_isolated_by_owner(self):
        run = await self.create_workflow({}, ("wire", "other"))
        current = await self.step(run)
        for index in range(12):
            await save_run_failure(self.sessions, run, current["execution_version"], ProcessingError(
                stage="fetch" if index < 10 else "store", source_id="wire", error_type="HTTPStatusError",
                reason="Authorization: Bearer private-preview-secret", http_status=404))
        snapshot = await workflow_progress(self.sessions, self.owner)
        item = snapshot["active"][str(run)]
        self.assertEqual(len(item["error_preview"]), 8)
        self.assertEqual(item["error_stage_counts"], {"fetch": 10, "store": 2})
        self.assertTrue(all(error["error"]["message"] for error in item["error_preview"]))
        self.assertNotIn("private-preview-secret", str(snapshot))
        self.assertEqual((await workflow_progress(self.sessions, uuid4()))["active"], {})

    async def step(self, run):
        await execute_run(run, session_factory=self.sessions)
        return await get_run_record(self.sessions, run, owner_id=self.owner)

    async def fail_job(self, job, **failure):
        payload = {key: job[key] for key in ("job_id", "claim", "run_id", "execution_version")}
        response = await self.exchange(dict(payload, ok=False, items=[], **failure))
        self.assertEqual(response.status_code, 200, response.text)
        self.assertTrue(response.json()["accepted"])

    async def test_workflow_persists_source_failure_and_shows_reason_without_trace(self):
        cases = [
            ({"error_type": "HTTPStatusError", "http_status": 404}, ErrorCode.SOURCE_GONE),
            ({"error_type": "HTTPStatusError", "http_status": 403}, ErrorCode.SOURCE_ACCESS),
            ({"error_type": "HTTPStatusError", "http_status": 429}, ErrorCode.SOURCE_RATE_LIMIT),
            ({"error_type": "SourceFormatError"}, ErrorCode.SOURCE_FORMAT),
            ({"error_type": "ConnectError"}, ErrorCode.SOURCE_NETWORK),
            ({"error_type": "OpenCliAuthError"}, ErrorCode.PLATFORM_LOGIN),
            ({"error_type": "OpenCliConnectionUnavailable"}, ErrorCode.DEVICE_OFFLINE),
            ({"error_type": "ReadTimeout"}, ErrorCode.TIMEOUT),
            ({"error_type": "OpenCliError", "error_code": ErrorCode.SOURCE_ACCESS}, ErrorCode.SOURCE_ACCESS),
            ({"error_type": "UnknownOldClientError"}, ErrorCode.SOURCE_UNAVAILABLE),
        ]
        for failure, code in cases:
            with self.subTest(code=code):
                run = await self.create_workflow({})
                first = await self.step(run)
                self.assertEqual(first["summary"]["progress"]["phase"], "waiting_device")
                job = (await self.exchange({})).json()
                await self.fail_job(job, error_reason="Authorization: Bearer private-provider-secret", **failure)
                final = await self.step(run)
                self.assertIn(final["status"], ("failed", "partial"))
                diagnostic = final["summary"]["diagnostics"]["failures"][0]
                self.assertEqual(diagnostic["error"]["code"], code)
                self.assertTrue(diagnostic["error"]["message"] and diagnostic["error"]["suggestion"])
                self.assertEqual(diagnostic["source_id"], "wire")
                response = await self.client.get(f"/api/runs/{run}/errors", headers=self.web_headers)
                self.assertEqual(response.status_code, 200, response.text)
                self.assertEqual(response.json()["items"][0]["error"]["code"], code)
                self.assertNotIn("private-provider-secret", response.text + str(final["summary"]))

    async def test_one_invalid_source_does_not_discard_other_source_results(self):
        import json
        run = await self.create_workflow({}, ("wire", "other"))
        await self.step(run)
        jobs = [(await self.exchange({})).json(), (await self.exchange({})).json()]
        for job in jobs:
            if json.loads(job["query"])["source"]["id"] == "wire":
                await self.fail_job(job, error_type="HTTPStatusError", http_status=410)
            else:
                payload = {key: job[key] for key in ("job_id", "claim", "run_id", "execution_version")}
                response = await self.exchange(dict(payload, ok=True, items=[{
                    "title": "有效资讯", "url": "https://news.example/ok", "content": "有效正文", "source_excerpt": "摘要"}]))
                self.assertEqual(response.status_code, 200, response.text)
        final = await self.step(run)
        self.assertEqual(final["status"], "partial")
        self.assertEqual(final["summary"]["stored_unique_identities"], 1)
        self.assertEqual(final["summary"]["failed_source_count"], 1)
        self.assertEqual(final["summary"]["diagnostics"]["failures"][0]["error"]["code"], ErrorCode.SOURCE_GONE)

    async def test_empty_source_is_not_a_source_error(self):
        async def empty(_):
            return []
        run = await self.create_workflow({})
        await self.execute_with_device(run, empty)
        final = await get_run_record(self.sessions, run, owner_id=self.owner)
        self.assertEqual(final["status"], "success")
        self.assertEqual(final["summary"]["diagnostics"]["failures"], [])
