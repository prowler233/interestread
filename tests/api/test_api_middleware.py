"""请求关联隔离、500 兜底，以及流式响应不被中间件缓冲或改写。"""
import asyncio
import json
import logging
import unittest
from uuid import UUID

import httpx
from fastapi import Request, HTTPException
from fastapi.responses import StreamingResponse
from sqlalchemy.exc import SQLAlchemyError

from config.api_settings import APISettings
from src.api.app import create_app
from src.contracts.errors import AppError, ErrorCode
from src.telemetry.tracing import _request_id, log_event
from src.telemetry.logging import StructuredFormatter


class RequestMiddlewareTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.app = create_app(session_factory=object(), api_settings=APISettings(_env_file=None))
        self.release = asyncio.Event()

        @self.app.get("/test/success")
        async def success(request: Request):
            await asyncio.sleep(0)
            return {"request_id": request.state.request_id, "context_id": _request_id.get()}

        @self.app.get("/test/error/{kind}")
        async def fail(kind: str):
            if kind == "http":
                raise HTTPException(401, "请重新登录", headers={"WWW-Authenticate": "Bearer"})
            if kind == "typed":
                raise AppError(ErrorCode.SOURCE_GONE, status_code=502)
            if kind == "database":
                raise SQLAlchemyError("private database query and password=hidden")
            raise RuntimeError("private request body and password=hidden")

        @self.app.get("/test/stream/{kind}")
        async def stream(kind: str):
            async def body():
                yield b"data: first\n\n"
                if kind == "broken":
                    raise RuntimeError("private streaming error")
                await self.release.wait()
                yield b"data: second\n\n"
            return StreamingResponse(body(), media_type="text/event-stream")

        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app, raise_app_exceptions=False), base_url="http://test")

    async def asyncTearDown(self):
        await self.client.aclose()

    async def test_request_ids_are_generated_and_isolated_between_concurrent_requests(self):
        responses = await asyncio.gather(*[self.client.get("/test/success", headers={"X-Request-ID": "spoofed"}) for _ in range(12)])
        ids = set()
        for response in responses:
            uid = response.headers["x-request-id"]
            UUID(uid)
            self.assertEqual(response.json(), {"request_id": uid, "context_id": uid})
            self.assertTrue(response.headers["server-timing"].startswith("app;dur="))
            ids.add(uid)
        self.assertEqual(len(ids), 12)
        self.assertIsNone(_request_id.get())

    async def test_all_error_paths_keep_request_headers_and_safe_response(self):
        for kind, status in (("http", 401), ("typed", 502), ("database", 503), ("unexpected", 500)):
            with self.subTest(kind=kind):
                response = await self.client.get("/test/error/" + kind)
                self.assertEqual(response.status_code, status)
                self.assertEqual(response.json()["request_id"], response.headers["x-request-id"])
                self.assertEqual(response.json()["trace_id"], response.headers["x-trace-id"])
                self.assertIn("app;dur=", response.headers["server-timing"])
                self.assertEqual(response.headers["x-content-type-options"], "nosniff")
                self.assertNotIn("private", response.text)
                self.assertNotIn("hidden", response.text)
        auth = await self.client.get("/test/error/http")
        self.assertEqual(auth.headers["www-authenticate"], "Bearer")

    async def test_access_log_uses_route_template_and_drops_secrets(self):
        with self.assertLogs("src.api.middleware", level=logging.INFO) as captured:
            response = await self.client.get("/test/error/secret-in-path?token=secret-in-query", headers={"Authorization": "Bearer secret-in-header"})
        payload = json.loads(captured.records[0].msg)
        self.assertEqual(payload["http_route"], "/test/error/{kind}")
        self.assertEqual(payload["request_id"], response.headers["x-request-id"])
        self.assertEqual(payload["http_status"], 500)
        self.assertIn("duration_ms", payload)
        self.assertNotIn("secret-in-", captured.output[0])
        persisted = json.loads(StructuredFormatter("api").format(captured.records[0]))
        self.assertEqual(persisted["request_id"], payload["request_id"])
        self.assertEqual(persisted["http_route"], "/test/error/{kind}")
        self.assertEqual(persisted["http_status"], 500)

    def scope(self, path):
        return {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"},
                "method": "GET", "path": path, "raw_path": path.encode(), "root_path": "", "headers": [],
                "query_string": b"", "scheme": "http", "http_version": "1.1", "server": ("test", 80), "client": ("127.0.0.1", 1000)}

    async def receive(self):
        return {"type": "http.request", "body": b"", "more_body": False}

    async def test_stream_first_chunk_arrives_before_producer_finishes(self):
        messages = []
        first = asyncio.Event()
        async def send(message):
            messages.append(message)
            if message.get("body") == b"data: first\n\n":
                first.set()
        task = asyncio.create_task(self.app(self.scope("/test/stream/normal"), self.receive, send))
        try:
            await asyncio.wait_for(first.wait(), 2)
            self.assertFalse(task.done())
            self.assertTrue(any(m["type"] == "http.response.start" for m in messages))
            self.release.set()
            await asyncio.wait_for(task, 2)
            self.assertEqual(b"".join(m.get("body", b"") for m in messages), b"data: first\n\ndata: second\n\n")
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_broken_stream_is_logged_without_sending_a_second_response(self):
        messages = []
        async def send(message):
            messages.append(message)
        with self.assertLogs("src.api.middleware", level=logging.INFO) as captured:
            with self.assertRaises(RuntimeError):
                await self.app(self.scope("/test/stream/broken"), self.receive, send)
        self.assertEqual(len([m for m in messages if m["type"] == "http.response.start"]), 1)
        self.assertEqual(b"".join(m.get("body", b"") for m in messages), b"data: first\n\n")
        self.assertTrue(json.loads(captured.records[0].msg)["stream_interrupted"])
