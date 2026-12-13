"""验证任务跨进程上下文、重投和错误脱敏，不依赖外部 Collector。"""
import unittest
from unittest.mock import patch
from uuid import uuid4

from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from src.tracing import RunIds, span, trace_headers, trace_id


class TracingTests(unittest.TestCase):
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
        self.assertNotIn("private-content", tool.to_json() + worker.to_json())

    def test_disabled_keeps_business_exception(self):
        with patch("src.tracing._provider", return_value=None):
            with self.assertRaisesRegex(ValueError, "原始错误"):
                with span("worker.execute", run_id=uuid4()):
                    self.assertEqual(trace_headers(), {})
                    raise ValueError("原始错误")
