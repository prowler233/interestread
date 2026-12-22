"""统一装配业务路由；各业务的接口实现在对应领域内。"""
from fastapi import APIRouter

from src.accounts.api import router as accounts
from src.analysis.api import router as analysis
from src.devices.api import router as devices
from src.news.api import router as news
from src.reports.api import router as reports, preview_router
from src.sources.api import router as sources
from src.tasks.api import router as tasks
from src.workflow.api import router as workflow

router = APIRouter(prefix="/api")
for business in (tasks, news, accounts, sources, devices, workflow, analysis, reports, preview_router):
    router.include_router(business)
