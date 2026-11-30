"""API 请求和响应模型。集中定义 body 和 response_model 的字段与校验规则。"""
from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from config.filter_settings import KeywordSettings
from src.db.failures import ProcessingError
from src.news.collect import CollectionResult
from src.news.filter import FilterOutcome


RunStatus = Literal["queued", "running", "success", "partial", "failed", "cancelled"]
ExecutionMode = Literal["workflow", "agent", "auto"]
ResolvedMode = Literal["workflow", "agent"]
FilterStatus = Literal["kept", "excluded", "insufficient", "failed"]

class RunCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_type: ExecutionMode = Field(default="auto", description="workflow 固定流程；agent 自主调查分析；auto 根据是否有 question 选择")
    question: str | None = Field(default=None, min_length=1, max_length=4000,
                                description="Agent 调查问题；第一版基于本站已入库资讯")
    run_id: UUID | None = Field(default=None, description="可选幂等 ID；同一 ID 重复提交只返回已有任务")
    source_ids: list[str] | None = Field(default=None, min_length=1, max_length=200,
                                        description="从服务器已启用来源中选择；省略使用全部已启用来源")
    filter_mode: Literal["keyword", "ai"] | None = None
    keyword: KeywordSettings | None = None
    ai_concurrency: int | None = Field(default=None, ge=1, le=8)
    ai_batch_size: int | None = Field(default=None, ge=1, le=200)

    @model_validator(mode="after")
    def validate_execution(self):
        if self.question is not None:
            self.question = self.question.strip()
            if not self.question:
                raise ValueError("question 不能为空")
        if self.task_type == "agent" and not self.question:
            raise ValueError("agent 任务需要 question")
        if self.task_type == "workflow" and self.question:
            raise ValueError("workflow 使用来源和筛选配置；自主调查问题请使用 agent 或 auto")
        if self.question and any(getattr(self, name) is not None for name in (
                "source_ids", "filter_mode", "keyword", "ai_concurrency", "ai_batch_size")):
            raise ValueError("独立分析不接受采集参数；请先采集入库，再提交调查问题")
        return self

class RunAccepted(BaseModel):
    run_id: UUID
    task_type: ExecutionMode
    resolved_mode: ResolvedMode
    status: RunStatus
    status_url: str
    result_url: str


from src.events.extract_event import Identity


class EventCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    news_item_id: UUID
    run_id: UUID | None = None
    mode: Literal["ai", "rules"] = "ai"
    identity: Identity | None = None
    expected_sources: list[str] = Field(default_factory=list, max_length=200)
    max_candidates: int = Field(default=500, ge=1, le=5000)
    deadline_seconds: int = Field(default=1800, ge=10, le=7200)


class EventRefresh(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: UUID | None = None

class RunRead(BaseModel):
    run_id: UUID
    task_type: ExecutionMode
    resolved_mode: ResolvedMode
    status: RunStatus
    started_at: datetime
    finished_at: datetime | None
    collected_at: datetime | None
    lease_expires_at: datetime
    summary: dict
    source_results: list[dict]
    source_failures: list[dict]
    error_count: int
    dispatch_count: int
    dispatch_attempts: int
    pending_since: datetime | None
    next_dispatch_at: datetime | None
    dispatch_error: str | None

class NewsRead(BaseModel):
    id: UUID
    title: str
    url: str
    channel: str
    source_id: str
    source_item_id: str | None
    source_excerpt: str
    content: str
    content_length: int
    author: str | None
    published_at: datetime | None
    rank: int | None
    source_position: int | None
    source_updated_at: datetime | None
    version_summary: str
    filter_status: FilterStatus
    filter_reason: str
    tags: list[str]
    ai_summary: str | None
    last_run_id: UUID
    first_seen_at: datetime
    last_seen_at: datetime

class ObservationRead(BaseModel):
    run_id: UUID
    position: int
    observed_at: datetime | None
    content_hash: str | None
    news_item_id: UUID
    channel: str
    source_id: str
    source_item_id: str | None
    rank: int | None
    source_position: int | None
    filter_status: FilterStatus
    filter_reason: str
    tags: list[str]
    ai_summary: str | None

class Page[T](BaseModel):
    items: list[T]
    total: int
    limit: int
    offset: int

class ErrorRead(ProcessingError):
    id: UUID
    run_id: UUID
    occurred_at: datetime


class PipelineResult(BaseModel):
    run_id: UUID
    status: Literal["success", "partial", "failed", "cancelled"]
    collection: CollectionResult
    outcomes: list[FilterOutcome] = Field(default_factory=list)
    errors: list[ProcessingError] = Field(default_factory=list)
    summary: dict = Field(default_factory=dict)
