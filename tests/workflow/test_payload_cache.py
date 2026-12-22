"""设备批次读取保持结果顺序和错误语义，同时减少 Redis 往返。"""
import unittest
from unittest.mock import AsyncMock, patch

from src.analysis.candidate_cache import PayloadCache


class PayloadBatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_batch_keeps_inline_results_order_and_expiry_code(self):
        inline = {"ok": True, "data": ["inline"]}
        payloads = [None, {"cache_key": "a"}, inline,
                    {"cache_key": "b", "error_code": "SOURCE_GONE"}]
        with patch.object(PayloadCache, "_call", new=AsyncMock(return_value=[
                '{"ok": true, "data": ["cached"]}', None])) as read:
            results = await PayloadCache.resolve_many(payloads)
        read.assert_awaited_once()
        self.assertEqual(results, [None, {"ok": True, "data": ["cached"]}, inline,
            {"ok": False, "failure_code": "cache_expired", "error_code": "SOURCE_GONE"}])
        self.assertEqual(payloads[1], {"cache_key": "a"})

    async def test_inline_batch_needs_no_cache_connection(self):
        with patch.object(PayloadCache, "_call", new=AsyncMock()) as read:
            self.assertEqual(await PayloadCache.resolve_many([None, {"ok": True}]), [None, {"ok": True}])
            self.assertEqual(await PayloadCache.resolve_many([]), [])
        read.assert_not_awaited()
