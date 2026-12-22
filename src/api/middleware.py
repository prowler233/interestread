"""请求关联与计时。直接转发 ASGI 消息，不读取正文或缓冲 SSE。"""
import logging
from time import perf_counter
from uuid import uuid4

from starlette.datastructures import MutableHeaders
from starlette.requests import Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from src.api.errors import error_run_id
from src.telemetry.tracing import log_event, request_context, trace_id

logger = logging.getLogger(__name__)


class RequestContextMiddleware:
    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        state = scope.setdefault("state", {})
        state["request_id"] = uuid4().hex  # 不信任客户端传入的排查标识。
        state["started_at"] = started = perf_counter()
        status = 500
        completed = False
        response_started = False

        async def send_response(message: Message):
            nonlocal status, completed, response_started
            if message["type"] == "http.response.start":
                status = message["status"]
                response_started = True
                headers = MutableHeaders(scope=message)
                headers["X-Request-ID"] = state["request_id"]
                headers.setdefault("X-Trace-ID", trace_id(error_run_id(Request(scope))))
                headers["Server-Timing"] = f"app;dur={(perf_counter() - started) * 1000:.3f}"
                headers.setdefault("X-Content-Type-Options", "nosniff")
            elif message["type"] == "http.response.body" and not message.get("more_body", False):
                completed = True
            await send(message)

        with request_context(state["request_id"]):
            try:
                await self.app(scope, receive, send_response)
            finally:
                route = getattr(scope.get("route"), "path", "<unmatched>")
                # 仅记录路由模板，查询串、正文、Cookie 和授权头不进入访问日志。
                quiet = status < 400 and (route.startswith("/health/") or route == "/api/device/exchange")
                log_event(logger, logging.DEBUG if quiet else logging.INFO,
                          "api.request", run_id=error_run_id(Request(scope)),
                          request_id=state["request_id"], http_method=scope["method"], http_route=route,
                          http_status=status, duration_ms=round((perf_counter() - started) * 1000, 3),
                          response_complete=completed, stream_interrupted=response_started and not completed)
