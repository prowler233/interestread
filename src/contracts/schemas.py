"""API 请求和响应模型。集中定义 body 和 response_model 的字段与校验规则。"""
from datetime import datetime
import re
from typing import Annotated, Literal
from pydantic import HttpUrl, StringConstraints
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, SecretStr, computed_field, field_validator, model_validator
from src.telemetry.tracing import trace_id as run_trace_id

from config.filter_settings import KeywordSettings
from src.tasks.failures import ErrorRead
from src.contracts.errors import ErrorCode
from src.devices.diagnostics import ConnectionEvent
from src.sources.collect import CollectionResult
from src.workflow.filter import FilterOutcome


RunStatus = Literal["queued", "running", "paused", "success", "partial", "failed", "cancelled"]
ExecutionMode = Literal["workflow", "agent"]
ResolvedMode = Literal["workflow", "agent"]
FilterStatus = Literal["kept", "excluded", "insufficient", "failed", "pending"]


class ReportReviewBody(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    result_hash: str = Field(pattern=r"^[a-f0-9]{64}$")
    answered: bool
    verdicts: list[Literal["supported", "contradicted", "uncertain"]] = Field(max_length=30)


class AccountCredentials(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    username: str = Field(min_length=2, max_length=64, pattern=r"^[\w.-]+$")
    password: SecretStr = Field(min_length=8, max_length=256)

    @field_validator("username")
    @classmethod
    def normalize_username(cls, value):
        return value.lower()


class PasswordChange(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    current_password: SecretStr = Field(min_length=8, max_length=256)
    new_password: SecretStr = Field(min_length=8, max_length=256)

    @model_validator(mode="after")
    def different_password(self):
        if self.current_password == self.new_password:
            raise ValueError("新密码与当前密码相同")
        return self


class RecoveryRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    username: str = Field(min_length=2, max_length=64, pattern=r"^[\w.-]+$")


class VerifyCode(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    code: SecretStr = Field(min_length=5, max_length=5)

    @field_validator("code")
    @classmethod
    def strict_code(cls, value):
        if not re.fullmatch(r"[0-9]{5}", value.get_secret_value()):
            raise ValueError("验证码必须为 5 位数字")
        return value


class RecoverPassword(RecoveryRequest, VerifyCode):
    new_password: SecretStr = Field(min_length=8, max_length=256)


class RegistrationEmail(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    email: str = Field(max_length=254, pattern=r"^[A-Za-z0-9_+.-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,63}$")


class Registration(AccountCredentials, RegistrationEmail, VerifyCode):
    pass


class BindEmail(RegistrationEmail):
    current_password: SecretStr = Field(min_length=8, max_length=256)


class UserLimits(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    active_limit: int | None = Field(ge=1, le=1000)
    daily_limit: int | None = Field(ge=1, le=100000)


class RegistrationSwitch(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool


class UserRead(BaseModel):
    id: UUID
    username: str
    created_at: datetime


class SessionRead(BaseModel):
    access_token: str = Field(repr=False)
    token_type: Literal["bearer"] = "bearer"
    expires_at: datetime


CredentialPurpose = Literal["analysis", "search"]


class CredentialBody(BaseModel):
    """只接受 Key；端点和模型权限由服务器决定。"""
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    api_key: SecretStr = Field(min_length=1, max_length=8192, repr=False)

    @field_validator("api_key")
    @classmethod
    def clean_key(cls, value):
        raw = value.get_secret_value()
        if raw != raw.strip() or any(ord(c) < 33 or ord(c) > 126 for c in raw):
            raise ValueError("API Key 必须为不含空白的可打印 ASCII 字符")
        return value


class CredentialRead(BaseModel):
    purpose: CredentialPurpose
    provider: str
    configured: bool
    updated_at: datetime


class UserPreferencesBody(BaseModel):
    """个人设置仅存用户表；null 清除该项个人覆盖。"""
    model_config = ConfigDict(extra="forbid")
    default_task_type: ExecutionMode | None = None
    source_ids: list[str] | None = None
    keyword: KeywordSettings | None = None
    notification_email: str | None = Field(default=None, min_length=3, max_length=320,
        pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$", description="Workflow 和 AI 调查结束通知的收件邮箱。")

    @field_validator("source_ids")
    @classmethod
    def validate_sources(cls, value):
        if value is None:
            return value
        if any(not source.strip() or len(source) > 200 for source in value):
            raise ValueError("来源 ID 不能为空或超过 200 字符")
        return list(dict.fromkeys(source.strip() for source in value))

    @field_validator("keyword")
    @classmethod
    def validate_keyword(cls, value):
        if value is not None:
            if len(value.include) + len(value.exclude) > 200 or any(
                    not word.strip() or len(word) > 512 for word in value.include + value.exclude):
                raise ValueError("关键词最多 200 条，每条必须为 1～512 字符")
            value.groups()
        return value


class SettingLocation(BaseModel):
    key: str
    scope: Literal["user", "server", "device"]
    storage: str
    edit_via: str


Capability = Annotated[str, StringConstraints(
    pattern=r"^(fetch_url|http_collect|[a-zA-Z0-9][a-zA-Z0-9_-]{0,62} (search|hot|trending|latest|top|hot-search|ranking))$")]


class NamedSource(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    name: str = Field(min_length=1, max_length=64)


class FeedBody(NamedSource):
    url: HttpUrl


class DeviceGrants(BaseModel):
    model_config = ConfigDict(extra="forbid")
    authorized: list[Capability] = Field(max_length=300)


class LocalItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: str = Field(default="", max_length=1000)
    url: HttpUrl
    author: str = Field(default="", max_length=256)
    source_excerpt: str = Field(default="", max_length=4000)
    content: str = Field(default="", max_length=500_000)
    published_at: str = Field(default="", max_length=80)
    source_item_id: str | None = Field(default=None, max_length=256)
    rank: int | None = None
    source_position: int | None = None
    source_updated_at: str = Field(default="", max_length=80)
    version_summary: str = Field(default="", max_length=4000)
    observed_at: str = Field(default="", max_length=80)


class TraceBatch(BaseModel):
    id: UUID
    payload: dict


class DeviceExchange(BaseModel):
    model_config = ConfigDict(extra="forbid")
    trace_batches: list[TraceBatch] = Field(default_factory=list, max_length=4)
    connection_events: list[ConnectionEvent] = Field(default_factory=list, max_length=50)
    connection_errors: dict[str, Literal["extension_disconnected", "daemon_stopped", "cli_missing", "timeout", "invalid_response", "command_failed", "status_unknown", "no_login_probe", "catalog_failed", "login_required"]] = Field(default_factory=dict, max_length=303)
    bridge: Literal["connected", "disconnected", "missing", "error"] | None = None
    login_status: dict[Capability, Literal["logged_in", "not_logged_in", "unknown", "error", "public"]] = Field(default_factory=dict, max_length=300)
    capabilities: list[Capability] | None = Field(default=None, max_length=300)
    job_id: UUID | None = None
    claim: UUID | None = None
    ok: bool = False
    items: list[LocalItem] = Field(default_factory=list, max_length=100)
    run_id: UUID | None = None
    execution_version: int | None = Field(default=None, ge=0)
    url: HttpUrl | None = None
    error_type: str | None = Field(default=None, max_length=80)
    error_reason: str | None = Field(default=None, max_length=1000)
    error_code: ErrorCode | None = None
    http_status: int | None = Field(default=None, ge=100, le=599)
    pagination: bool | None = None
    claim_scope: Literal["builtin", "platform"] | None = None
    traceparent: str | None = Field(default=None, max_length=128,
        pattern=r"^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$")

    @model_validator(mode="after")
    def valid_exchange(self):
        if bool(self.job_id) != bool(self.claim) or (self.job_id and self.capabilities is not None):
            raise ValueError("设备请求与领取凭证不匹配")
        return self


class SettingsSource(BaseModel):
    id: str
    name: str
    channel: Literal["newsnow", "feed", "opencli"]
    enabled: bool
    authorized: bool
    selected: bool
    unavailable_reason: str | None = None
    failure_reason: str | None = None
    login_status: str | None = None
    available: bool = True


class DevicePairStart(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    client_id: str = Field(min_length=8, max_length=128, pattern=r"^[A-Za-z0-9._:-]+$")
    name: str = Field(min_length=1, max_length=64)
    local: bool = False


class DevicePairCode(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: UUID
    secret: str = Field(min_length=16, max_length=256)


class UserSettingsRead(BaseModel):
    """个人设置、应用中性初值和安全系统摘要，不返回连接凭据。"""
    preferences: UserPreferencesBody
    defaults: UserPreferencesBody
    effective: UserPreferencesBody
    origins: dict[str, str]
    devices: list[dict] = Field(default_factory=list)
    feeds: list[dict] = Field(default_factory=list)
    sources: list[SettingsSource]
    server: dict
    locations: list[SettingLocation]


class FollowupCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    question: str = Field(min_length=1, max_length=4000)
    request_id: UUID
    selected_news_ids: list[UUID] = Field(default_factory=list, max_length=5)

    @model_validator(mode="after")
    def strip_question(self):
        self.question = self.question.strip()
        if not self.question:
            raise ValueError("追问不能为空")
        return self


class RunCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_type: ExecutionMode | None = Field(default=None, description="workflow 关键词采集；agent 自主调查；省略时使用个人数据库模式，未设置采用应用缺省 agent")
    question: str | None = Field(default=None, min_length=1, max_length=4000,
                                description="AI 调查问题，按 investigation_scope 限定取证范围")
    analysis_provider: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]{0,63}$")
    analysis_model: str | None = Field(default=None, min_length=1, max_length=200)
    selected_news_ids: list[UUID] = Field(default_factory=list, max_length=5)
    investigation_scope: Literal["library", "comprehensive"] | None = None
    run_id: UUID | None = Field(default=None, description="可选幂等 ID；同一 ID 重复提交只返回已有任务")
    source_ids: list[str] | None = Field(default=None, min_length=1,
                                        description="从已启用且授权来源中选择；个人任务省略时使用个人来源选择，未选择时不能运行 Workflow")
    keyword: KeywordSettings | None = None
    max_items: int = Field(default=200, ge=1, le=5000,
                           description="Workflow 目标收录上限；通过关键词筛选且规范化 URL 去重后计数，排除项不占名额；来源耗尽时按实际数量结束。")

    @model_validator(mode="after")
    def validate_execution(self):
        if self.task_type == "workflow" and self.selected_news_ids:
            raise ValueError("资讯引用仅适用于 Agent 调查")
        if self.task_type == "workflow" and self.investigation_scope is not None:
            raise ValueError("调查范围仅适用于 AI 调查")
        if self.question is not None:
            self.question = self.question.strip()
            if not self.question:
                raise ValueError("question 不能为空")
        if (self.analysis_provider or self.analysis_model) and self.task_type == "workflow":
            raise ValueError("Workflow 不接受分析模型选择")
        if self.analysis_provider and not self.analysis_model:
            raise ValueError("选择分析服务商时需要模型名称")
        if self.task_type == "agent" and not self.question:
            raise ValueError("agent 任务需要 question")
        if self.task_type == "workflow" and self.question:
            raise ValueError("workflow 使用来源和筛选配置；自主调查问题请使用 agent")
        if self.question and any(getattr(self, name) is not None for name in (
                "source_ids", "keyword")):
            raise ValueError("独立分析不接受采集参数；请先采集入库，再提交调查问题")
        return self

class TracedRun(BaseModel):
    run_id: UUID

    @computed_field
    @property
    def trace_id(self) -> str:
        return run_trace_id(self.run_id)


class RunAccepted(TracedRun):
    task_type: ExecutionMode
    resolved_mode: ResolvedMode
    status: RunStatus
    status_url: str
    result_url: str


class RunRead(TracedRun):
    target: int | None = None
    task_title: str | None = None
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
    delivery_failed: bool | None

class RunDeleteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_ids: list[UUID] = Field(min_length=1, max_length=200)


class RunDeleteResult(BaseModel):
    deleted: list[UUID]


class NewsTaskRead(BaseModel):
    run_id: UUID
    task_title: str
    task_type: ExecutionMode
    started_at: datetime
    categories: list[str] = Field(default_factory=list)


class NewsRead(BaseModel):
    tasks: list[NewsTaskRead] = Field(default_factory=list)
    category: str | None = None
    purged_at: datetime | None = None
    id: UUID
    title: str
    url: str
    channel: str
    source_id: str
    source_excerpt: str
    source_details: dict = Field(default_factory=dict)
    published_at: datetime | None
    filter_status: FilterStatus
    filter_reason: str
    tags: list[str]
    ai_summary: str | None
    last_run_id: UUID | None = None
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
    source_details: dict = Field(default_factory=dict)
    filter_status: FilterStatus
    filter_reason: str
    tags: list[str]
    ai_summary: str | None

class Page[T](BaseModel):
    items: list[T]
    total: int
    limit: int
    offset: int


class NewsPage(Page[NewsRead]):
    unique_total: int | None = None


class NewsClearResult(BaseModel):
    deleted: int


class PipelineResult(BaseModel):
    run_id: UUID
    status: Literal["success", "partial", "failed", "cancelled"]
    collection: CollectionResult
    outcomes: list[FilterOutcome] = Field(default_factory=list)
    errors: list[ErrorRead] = Field(default_factory=list)
    summary: dict = Field(default_factory=dict)
