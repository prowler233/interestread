"""验证任务跨进程上下文、统一简略日志、Trace 完整诊断与脱敏，不依赖外部 Collector。"""
import asyncio
import json
import logging
import unittest
from unittest.mock import patch
from uuid import uuid4

from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from src.tracing import (
    RunIds, current_span_id, exception_details, log_event, log_exception, span,
    trace_headers, trace_id,
)

LOG_FIELDS = {"timestamp", "level", "component", "event", "run_id", "trace_id",
              "span_id", "stage", "source_id", "error_type", "attempts", "repeated"}
TRACE_FIELDS = {"error.type", "exception.type", "exception.message", "exception.stacktrace",
                "code.file.path", "code.function.name", "code.line.number",
                "stage", "source_id", "request_target", "http.response.status_code", "attempts"}


class TracingTests(unittest.TestCase):
    def test_repeated_failures_keep_first_trace_and_report_suppressed_count(self):
        from src.tracing import flush_repeats, RoutineLogFilter
        logger = logging.getLogger("src.test.aggregation")
        run = uuid4()
        with self.assertLogs(logger, level="WARNING") as captured:
            for _ in range(4):
                log_event(logger, logging.WARNING, "device_sync_failed", run_id=run,
                          stage="device_sync", source_id="wire", error_type="TimeoutError",
                          http_status=500, unknown="drop")
            flush_repeats()
        self.assertEqual(len(captured.records), 2)
        first = json.loads(captured.records[0].msg)
        self.assertEqual(first["trace_id"], trace_id(run))
        self.assertEqual(first["source_id"], "wire")
        self.assertEqual(first["stage"], "device_sync")
        self.assertEqual(set(first) - LOG_FIELDS, set())
        self.assertNotIn("http_status", first)
        self.assertNotIn("unknown", first)
        self.assertEqual(json.loads(captured.records[1].msg)["repeated"], 3)
        for status in (200, 503):
            record = logging.LogRecord("uvicorn.access", logging.INFO, "", 0, "",
                                       ("localhost", "POST", "/api/device/exchange", "1.1", status), None)
            RoutineLogFilter().filter(record)
            self.assertEqual(record.levelno, logging.DEBUG if status == 200 else logging.INFO)

    def test_redelivery_parent_and_full_exception_only_on_most_relevant_span(self):
        provider = TracerProvider(id_generator=RunIds())
        self.addCleanup(provider.shutdown)
        exported = InMemorySpanExporter()
        provider.add_span_processor(SimpleSpanProcessor(exported))
        run, other = uuid4(), uuid4()
        with patch("src.tracing._provider", return_value=provider):
            with span("api.submit", run_id=run, root=True):
                pass
            with span("outbox.publish", run_id=run):
                headers = trace_headers()
            with self.assertRaises(ValueError):
                with span("worker.execute", run_id=run, headers=headers):
                    with span("agent.tool"):
                        raise ValueError("token=private-token password=private-pass")
            with span("outbox.publish", run_id=other):
                foreign = trace_headers()
            with span("worker.execute", run_id=run, headers=foreign):
                pass
        root, publish, tool, worker, unrelated, retry = exported.get_finished_spans()
        self.assertIsNone(root.parent)
        self.assertEqual(trace_id(run), format(root.context.trace_id, "032x"))
        self.assertEqual(publish.parent.span_id, root.context.span_id)
        self.assertEqual(worker.parent.span_id, publish.context.span_id)
        self.assertEqual(tool.parent.span_id, worker.context.span_id)
        self.assertEqual(retry.parent.span_id, root.context.span_id)
        self.assertNotEqual(retry.context.span_id, worker.context.span_id)
        self.assertNotEqual(unrelated.context.trace_id, root.context.trace_id)
        self.assertEqual(tool.status.status_code.name, "ERROR")
        attributes = dict(tool.attributes)
        self.assertEqual(attributes["error.type"], "ValueError")
        self.assertEqual(attributes["exception.type"], "ValueError")
        self.assertNotIn("private-token", attributes["exception.message"])
        self.assertNotIn("private-pass", attributes["exception.stacktrace"])
        self.assertIn("exception.stacktrace", attributes)
        self.assertTrue(attributes["code.file.path"].endswith("tests/test_tracing.py"))
        self.assertEqual(attributes["code.function.name"],
                         "test_redelivery_parent_and_full_exception_only_on_most_relevant_span")
        self.assertIsInstance(attributes["code.line.number"], int)
        self.assertEqual([event.name for event in tool.events], ["exception"])
        event = dict(tool.events[0].attributes)
        self.assertTrue({"exception.type", "exception.message", "exception.stacktrace",
                         "code.file.path", "code.function.name", "code.line.number"} <= set(event))
        self.assertNotIn("duration_ms", attributes)
        # 上层 Span 只标记失败，不重复记录异常详情。
        worker_attrs = dict(worker.attributes)
        self.assertEqual(worker_attrs.get("error.type"), "ValueError")
        self.assertNotIn("exception.stacktrace", worker_attrs)
        self.assertFalse(worker.events)
        for item in exported.get_finished_spans():
            self.assertFalse(set(item.attributes) & {"duration_ms", "file", "function", "line"})

    def test_structured_exception_log_is_brief_and_falls_back_when_trace_disabled(self):
        logger = logging.getLogger("test.structured_exception")
        try:
            raise ValueError("password=private-pass token=tok-private Cookie: sid=private-cookie")
        except ValueError as exc:
            with patch("src.tracing._provider", return_value=None), \
                    self.assertLogs(logger, level="ERROR") as captured:
                log_exception(
                    logger, "test_failure", exc, run_id=uuid4(), level=logging.ERROR,
                    stage="content", source_id="wire", attempts=3,
                    request_target="https://example.org/feed?token=private-token&page=2",
                    http_status=502, duration_ms=12.5, retry_count=2,
                    context={"api_key": "private-key"},
                )
        row = json.loads(captured.records[0].msg)
        self.assertEqual(set(row) & LOG_FIELDS, LOG_FIELDS - {"span_id", "repeated"})
        self.assertEqual(row["level"], "ERROR")
        self.assertEqual(row["component"], "test.structured_exception")
        self.assertEqual(row["error_type"], "ValueError")
        self.assertEqual(row["stage"], "content")
        self.assertEqual(row["source_id"], "wire")
        self.assertEqual(row["attempts"], 3)
        for key in ("file", "function", "line", "duration_ms", "retry_count", "context", "request_target"):
            self.assertNotIn(key, row)
        # Trace 不可用时日志持久化脱敏异常栈作兜底。
        self.assertIn("exception.stacktrace", row)
        self.assertIn("exception.message", row)
        self.assertTrue(row["code.file.path"].endswith("tests/test_tracing.py"))
        self.assertEqual(row["code.function.name"],
                         "test_structured_exception_log_is_brief_and_falls_back_when_trace_disabled")
        self.assertIsInstance(row["code.line.number"], int)
        rendered = captured.records[0].msg
        for secret in ("private-pass", "tok-private", "private-cookie", "private-token", "private-key"):
            self.assertNotIn(secret, rendered)
        self.assertIn("[REDACTED]", rendered)

    def test_trace_available_log_omits_exception_details_and_sets_trace_attrs(self):
        logger = logging.getLogger("test.trace_available")
        provider = TracerProvider(id_generator=RunIds())
        self.addCleanup(provider.shutdown)
        exported = InMemorySpanExporter()
        provider.add_span_processor(SimpleSpanProcessor(exported))
        try:
            raise TimeoutError("password=private-pass")
        except TimeoutError as exc:
            with patch("src.tracing._provider", return_value=provider):
                with span("workflow.content", run_id=uuid4()) as current:
                    with self.assertLogs(logger, level="ERROR") as captured:
                        log_exception(
                            logger, "content_failed", exc, stage="content", source_id="wire",
                            attempts=2, request_target="https://example.org/a?token=private-token",
                            http_status=504,
                        )
                    run = current.get_span_context()
        row = json.loads(captured.records[0].msg)
        self.assertNotIn("exception.stacktrace", row)
        self.assertNotIn("exception.message", row)
        self.assertEqual(row["attempts"], 2)
        self.assertEqual(row["span_id"], format(run.span_id, "016x"))
        span_row = exported.get_finished_spans()[0]
        attrs = dict(span_row.attributes)
        self.assertEqual(attrs["error.type"], "TimeoutError")
        self.assertEqual(attrs["exception.type"], "TimeoutError")
        self.assertEqual(attrs["stage"], "content")
        self.assertEqual(attrs["source_id"], "wire")
        self.assertEqual(attrs["http.response.status_code"], 504)
        self.assertEqual(attrs["attempts"], 2)
        self.assertIn("request_target", attrs)
        self.assertTrue(attrs["code.file.path"].endswith("tests/test_tracing.py"))
        self.assertEqual(attrs["code.function.name"],
                         "test_trace_available_log_omits_exception_details_and_sets_trace_attrs")
        self.assertIsInstance(attrs["code.line.number"], int)
        self.assertNotIn("private-pass", attrs["exception.message"])
        self.assertNotIn("private-token", attrs["exception.stacktrace"])
        self.assertEqual(span_row.status.status_code.name, "ERROR")

    def test_exception_details_reuses_redaction_and_prefers_project_frames(self):
        try:
            raise ValueError("password=private-pass")
        except ValueError as exc:
            details = exception_details(exc)
        self.assertEqual(details["exception.type"], "ValueError")
        self.assertEqual(details["exception.message"], "password=[REDACTED]")
        self.assertNotIn("private-pass", details["exception.stacktrace"])
        self.assertTrue(details["code.file.path"].endswith("tests/test_tracing.py"))
        self.assertEqual(details["code.function.name"],
                         "test_exception_details_reuses_redaction_and_prefers_project_frames")
        self.assertIsInstance(details["code.line.number"], int)

    def test_disabled_keeps_business_exception(self):
        with patch("src.tracing._provider", return_value=None):
            with self.assertRaisesRegex(ValueError, "原始错误"):
                with span("worker.execute", run_id=uuid4()):
                    self.assertEqual(trace_headers(), {})
                    raise ValueError("原始错误")


class LoggingTests(unittest.IsolatedAsyncioTestCase):
    async def test_concurrent_logs_do_not_mix_tasks_and_console_hides_span_id(self):
        from src.logging_setup import ConsoleFormatter
        logger = logging.getLogger("test.correlation")
        provider = TracerProvider(id_generator=RunIds())
        self.addCleanup(provider.shutdown)

        async def emit(run):
            with span("worker.execute", run_id=run):
                with span("agent.model"):
                    await asyncio.sleep(0)
                    log_event(logger, logging.INFO, "model")
                    return str(run), current_span_id(run)

        with self.assertLogs(logger, level="INFO") as captured:
            with patch("src.tracing._provider", return_value=provider):
                spans = dict(await asyncio.gather(emit(uuid4()), emit(uuid4())))
            with patch("src.tracing._provider", return_value=None):
                with span("worker.execute", run_id=uuid4()):
                    log_event(logger, logging.INFO, "disabled")
            log_event(logger, logging.INFO, "global")
        events = [json.loads(record.getMessage()) for record in captured.records]
        for row in events[:2]:
            self.assertEqual(row["trace_id"], trace_id(row["run_id"]))
            self.assertEqual(row["span_id"], spans[row["run_id"]])
            self.assertRegex(row["span_id"], "^[0-9a-f]{16}$")
            self.assertEqual(row["component"], "test.correlation")
            self.assertIn("timestamp", row)
        self.assertNotIn("span_id", events[2])
        self.assertEqual(events[2]["trace_id"], trace_id(events[2]["run_id"]))
        self.assertNotIn("run_id", events[3])
        console = json.loads(ConsoleFormatter().format(captured.records[0]))
        self.assertNotIn("span_id", console)
        self.assertIn("span_id", captured.records[0].getMessage())
