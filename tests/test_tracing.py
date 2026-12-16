"""验证任务跨进程上下文、重投和错误脱敏，不依赖外部 Collector。"""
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
    RunIds, current_span_id, log_event, log_exception, span, trace_headers, trace_id,
)


class TracingTests(unittest.TestCase):
    def test_repeated_failures_keep_first_trace_and_report_suppressed_count(self):
        from src.tracing import flush_repeats, RoutineLogFilter
        logger = logging.getLogger("src.test.aggregation")
        run = uuid4()
        with self.assertLogs(logger, level="WARNING") as captured:
            for _ in range(4):
                log_event(logger, logging.WARNING, "device_sync_failed", run_id=run, error_type="TimeoutError")
            flush_repeats()
        self.assertEqual(len(captured.records), 2)
        self.assertEqual(json.loads(captured.records[0].msg)["trace_id"], trace_id(run))
        self.assertEqual(json.loads(captured.records[1].msg)["repeated"], 3)
        for status in (200, 503):
            record = logging.LogRecord("uvicorn.access", logging.INFO, "", 0, "",
                                       ("localhost", "POST", "/api/device/exchange", "1.1", status), None)
            RoutineLogFilter().filter(record)
            self.assertEqual(record.levelno, logging.DEBUG if status == 200 else logging.INFO)

    def test_redelivery_parent_and_redaction(self):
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
                        raise ValueError("private-content")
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
        self.assertIn("duration_ms", attributes)
        self.assertEqual([event.name for event in tool.events], ["exception"])
        self.assertEqual(dict(tool.events[0].attributes), {"exception.type": "ValueError"})
        for item in exported.get_finished_spans():
            self.assertFalse(set(item.attributes) - {"error.type", "duration_ms"})
        self.assertNotIn("private-content", tool.to_json() + worker.to_json())

    def test_structured_exception_fields_and_sensitive_redaction(self):
        logger = logging.getLogger("test.structured_exception")
        try:
            raise ValueError(
                "password=private-pass token=tok-private Cookie: sid=private-cookie")
        except ValueError as exc:
            with self.assertLogs(logger, level="ERROR") as captured:
                log_exception(
                    logger, "test_failure", exc,
                    request_target="https://example.org/feed?token=private-token&page=2",
                    duration_ms=12.5, retry_count=2,
                    context={"source_id": "wire", "api_key": "private-key"},
                )
        row = json.loads(captured.records[0].msg)
        for key in ("file", "function", "line", "exception_type", "exception_detail",
                    "stack", "request_target", "duration_ms", "retry_count", "context"):
            self.assertIn(key, row)
        self.assertEqual(row["exception_type"], "ValueError")
        self.assertEqual(row["function"], "test_structured_exception_fields_and_sensitive_redaction")
        self.assertEqual(row["duration_ms"], 12.5)
        self.assertEqual(row["retry_count"], 2)
        self.assertEqual(row["context"]["source_id"], "wire")
        self.assertEqual(row["context"]["api_key"], "[REDACTED]")
        rendered = captured.records[0].msg
        for secret in ("private-pass", "tok-private", "private-cookie",
                       "private-token", "private-key"):
            self.assertNotIn(secret, rendered)
        self.assertIn("[REDACTED]", rendered)

    def test_disabled_keeps_business_exception(self):
        with patch("src.tracing._provider", return_value=None):
            with self.assertRaisesRegex(ValueError, "原始错误"):
                with span("worker.execute", run_id=uuid4()):
                    self.assertEqual(trace_headers(), {})
                    raise ValueError("原始错误")


class LoggingTests(unittest.IsolatedAsyncioTestCase):
    async def test_concurrent_logs_do_not_mix_tasks(self):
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
        self.assertIsNone(events[2]["span_id"])
        self.assertEqual(events[2]["trace_id"], trace_id(events[2]["run_id"]))
        self.assertNotIn("run_id", events[3])
