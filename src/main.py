"""FastAPI 启动入口。初始化数据库，注册路由、健康检查和通用异常处理。"""
import asyncio
import logging
from src.tracing import log_event
from pathlib import Path
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from src.service.limit_service import LimitExceeded, LimiterUnavailable
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from config.api_settings import APISettings
from config.connect_settings import DatabaseSettings
from src.db.database import initialize_database
from src.router import account_router, router

logger = logging.getLogger(__name__)


def create_app(*, session_factory=None, api_settings=None):
    @asynccontextmanager
    async def lifespan(app):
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
    app.include_router(account_router)
    web = Path(__file__).resolve().parents[1] / "frontend" / "dist"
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
        return JSONResponse({"detail": str(exc)}, status_code=429,
                            headers={"Retry-After": str(exc.retry_after), "Cache-Control": "no-store"})

    @app.exception_handler(LimiterUnavailable)
    async def unavailable_limiter(request, exc):
        return JSONResponse({"detail": "请求限流服务暂不可用"}, status_code=503)

    @app.exception_handler(RequestValidationError)
    async def invalid_request(request, exc):
        return JSONResponse(status_code=422, content={"detail": [
            {"loc": list(error["loc"]), "msg": error["msg"], "type": error["type"]}
            for error in exc.errors()]})

    @app.exception_handler(SQLAlchemyError)
    async def unavailable_database(request, exc):
        log_event(logger, logging.ERROR, "api_database_error", error_type=type(exc).__name__)
        return JSONResponse(status_code=503, content={"detail": "数据库暂不可用，请稍后重试"})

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
