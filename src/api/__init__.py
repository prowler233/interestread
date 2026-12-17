"""应用 HTTP 路由。"""
from fastapi import APIRouter

from src.api import accounts, news, sources, tasks


router = APIRouter(prefix="/api")
router.include_router(tasks.router)
router.include_router(news.router)
router.include_router(accounts.router)
router.include_router(sources.router)
router.include_router(tasks.preview_router)
