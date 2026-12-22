"""OpenCLI 把结构化错误写到 stdout，需要正确区分空结果、登录态和命令错误。"""
import json
import unittest

from src.devices.opencli import opencli_failure
from src.sources.errors import OpenCliAuthError, OpenCliError


def failure(code, message="", hint=""):
    return json.dumps({"ok": False, "error": {"code": code, "message": message,
                                               "hint": hint, "exitCode": 1}}).encode()


class OpenCliFailureTests(unittest.TestCase):
    def test_empty_result_and_not_found_are_empty_sources_not_errors(self):
        self.assertEqual(json.loads(opencli_failure(failure("EMPTY_RESULT"), b"", 66)),
                         {"ok": True, "data": []})
        self.assertEqual(json.loads(opencli_failure(failure("NOT_FOUND", "No results found"), b"", 1)),
                         {"ok": True, "data": []})

    def test_auth_required_on_stdout_is_classified_as_auth_error(self):
        payload = failure("AUTH_REQUIRED", "Search results are blocked behind a login wall",
                          "Please log in")
        with self.assertRaises(OpenCliAuthError):
            opencli_failure(payload, b"", 77)

    def test_unknown_error_keeps_structured_code_message_and_hint(self):
        payload = failure("BROWSER_CONNECT", "browser bridge unavailable", "Check Chrome")
        with self.assertRaisesRegex(OpenCliError, "BROWSER_CONNECT.*browser bridge unavailable.*Check Chrome"):
            opencli_failure(payload, b"", 69)

    def test_timeout_error_is_retryable_timeout(self):
        with self.assertRaises(TimeoutError):
            opencli_failure(failure("TIMEOUT", "command timed out"), b"", 75)
