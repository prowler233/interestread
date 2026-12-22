"""FastAPI 启动入口。初始化数据库，注册路由、健康检查和通用异常处理。"""
import asyncio
import logging
import time
from src.telemetry.tracing import log_exception
from src.telemetry.logging import configure_logging
from pathlib import Path
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException
from fastapi.responses import JSONResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from src.tasks.limits import LimitExceeded, LimiterUnavailable
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from config.api_settings import APISettings
from config.connect_settings import DatabaseSettings
from src.db.database import initialize_database
from src.api import router
from src.api.errors import error_response, error_run_id, HTTP_CODES, validation_details
from src.contracts.errors import AppError, ErrorCode
from src.api.middleware import RequestContextMiddleware

logger = logging.getLogger(__name__)
configure_logging("api")


def create_app(*, session_factory=None, api_settings=None):
    @asynccontextmanager
    async def lifespan(app):
        configure_logging("api")
        app.state.api_settings = api_settings or APISettings()
        engine = None
        if session_factory is None:
            url = DatabaseSettings().sqlalchemy_url()
            await asyncio.to_thread(initialize_database, url)
            engine = create_async_engine(url, hide_parameters=True)
            app.state.sessions = async_sessionmaker(engine)
        else:
            app.state.sessions = session_factory
        try:
            yield
        finally:
            if engine is not None:
                await engine.dispose()

    app = FastAPI(title="InteretRead API", version="0.1.0", lifespan=lifespan,
                  description="按 task_type 选择固定采集流程或 Agent 调查分析，查询任务、资讯、历史及分析追踪。")
    app.include_router(router)

    app.add_middleware(RequestContextMiddleware)

    web = Path(__file__).resolve().parents[2] / "frontend" / "dist"
    app.mount("/assets", StaticFiles(directory=web / "assets", check_dir=False), name="assets")

    @app.get("/admin", include_in_schema=False)
    @app.get("/admin/login", include_in_schema=False)
    @app.get("/login", include_in_schema=False)
    @app.get("/", include_in_schema=False)
    async def home():
        if not (web / "index.html").is_file():
            return JSONResponse({"detail": "工作台尚未构建，请联系管理员"}, status_code=503)
        return FileResponse(web / "index.html", headers={
            "Cache-Control": "no-store", "Referrer-Policy": "no-referrer",
            "Content-Security-Policy": "default-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"})

    @app.exception_handler(LimitExceeded)
    async def over_limit(request, exc):
        return error_response(request, ErrorCode.RATE_LIMIT, 429, detail=str(exc),
                              headers={"Retry-After": str(exc.retry_after)})

    @app.exception_handler(LimiterUnavailable)
    async def unavailable_limiter(request, exc):
        return error_response(request, ErrorCode.STORAGE, 503, detail="请求限流服务暂不可用，请稍后重试。")

    @app.exception_handler(HTTPException)
    async def expected_http_error(request, exc):
        return error_response(request, HTTP_CODES.get(exc.status_code, ErrorCode.UNKNOWN), exc.status_code,
                              detail=exc.detail, headers=exc.headers)

    @app.exception_handler(AppError)
    async def application_error(request, exc):
        log_exception(logger, "api_application_error", exc, run_id=error_run_id(request), http_status=exc.status_code)
        return error_response(request, exc.info.code, exc.status_code)

    @app.exception_handler(RequestValidationError)
    async def invalid_request(request, exc):
        return error_response(request, ErrorCode.INVALID_INPUT, 422, detail=validation_details(exc))

    @app.exception_handler(SQLAlchemyError)
    async def unavailable_database(request, exc):
        elapsed = round((time.perf_counter() - getattr(request.state, "started_at", time.perf_counter())) * 1000, 3)
        log_exception(logger, "api_database_error", exc, run_id=error_run_id(request),
                      request_id=request.state.request_id,
                      request_target=f"{request.method} {getattr(request.scope.get('route'), 'path', '<unmatched>')}",
                      duration_ms=elapsed, retry_count=0,
                      context={"component": "api"})
        return error_response(request, ErrorCode.DATABASE, 503)

    @app.exception_handler(Exception)
    async def unhandled_error(request, exc):
        elapsed = round((time.perf_counter() - getattr(request.state, "started_at", time.perf_counter())) * 1000, 3)
        log_exception(logger, "api_unhandled_error", exc, run_id=error_run_id(request),
                      request_id=request.state.request_id,
                      request_target=f"{request.method} {getattr(request.scope.get('route'), 'path', '<unmatched>')}",
                      duration_ms=elapsed, retry_count=0,
                      context={"component": "api"})
        return error_response(request, ErrorCode.UNKNOWN, 500)

    @app.get("/health/live", tags=["健康检查"])
    async def live():
        return {"status": "ok"}

    @app.get("/health/ready", tags=["健康检查"])
    async def ready(request: Request):
        async with request.app.state.sessions() as session:
            await session.execute(text("SELECT 1"))
        return {"status": "ready"}

    return app

app = create_app()
