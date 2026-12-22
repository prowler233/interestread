"""重试策略及配置分层测试；不请求外部模型。"""
import os
import unittest
from unittest.mock import patch

import httpx
from pydantic import ValidationError

from src.analysis.settings import AgentSettings
from src.analysis.agent.retry import classify_error, retry_delay


def http_error(status, code=None, headers=None):
    request = httpx.Request("POST", "https://model.example/api")
    return httpx.HTTPStatusError("模拟 HTTP 错误", request=request,
        response=httpx.Response(status, request=request, headers=headers, json={"error": {"code": code}}))


class RetryTests(unittest.TestCase):
    def test_only_transient_errors_retry(self):
        for status in (400, 401, 403, 404, 422):
            self.assertEqual(classify_error(http_error(status)).kind, "permanent")
        for status in (429, 500, 502, 503):
            self.assertEqual(classify_error(http_error(status)).kind, "transient")
        self.assertEqual(classify_error(TimeoutError()).kind, "transient")
        self.assertEqual(classify_error(ValueError()).kind, "permanent")
        self.assertEqual(classify_error(FileNotFoundError()).kind, "permanent")
        self.assertEqual(classify_error(PermissionError()).kind, "permanent")

    def test_context_overflow_is_separate_from_network_retry(self):
        self.assertEqual(classify_error(http_error(400, "context_length_exceeded")).kind, "context_overflow")
        self.assertEqual(classify_error(http_error(400, "invalid_api_key")).kind, "permanent")

    def test_unread_stream_retains_status_and_retry_hint(self):
        request = httpx.Request("POST", "https://model.example/fetch")
        for status, expected in ((404, "permanent"), (429, "transient")):
            response = httpx.Response(status, request=request,
                stream=httpx.ByteStream(b'{"error":{"code":"not_found"}}'), headers={"Retry-After": "2"})
            with self.assertRaises(httpx.HTTPStatusError) as error:
                response.raise_for_status()
            result = classify_error(error.exception)
            self.assertEqual((result.kind, result.status_code, result.delay_hint), (expected, status, 2))

    def test_backoff_honors_retry_after_and_caps_exponent(self):
        policy = classify_error(http_error(429, headers={"Retry-After": "60"}))
        settings = {"retry_initial_seconds": 1, "retry_max_seconds": 10}
        self.assertEqual(retry_delay(5, settings, policy.delay_hint), 60)
        self.assertLessEqual(retry_delay(100, settings), 10)
        self.assertGreaterEqual(retry_delay(2, settings), 1)

    def test_nested_environment_overrides_file_values(self):
        with patch.dict(os.environ, {"AGENT_RUNTIME__MODEL_RETRIES": "3"}):
            settings = AgentSettings(_env_file=None, runtime={"model_retries": 0}, context={"overflow_retries": 2})
        self.assertEqual(settings.runtime.model_retries, 3)
        self.assertEqual(settings.effective_limits()["overflow_retries"], 2)
        with self.assertRaises(ValidationError):
            AgentSettings(_env_file=None, context={"unexpected": 1})
