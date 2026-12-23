"""SQLAlchemy 声明式业务模型；共享元数据与 Core 查询表对象。"""
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    Boolean, Table, Column, CheckConstraint, ForeignKey, Index, Integer,
    Text, String, UniqueConstraint, text, func,
)
from src.db.mysql import JSONDocument as JSONB, UTCDateTime as DateTime, UUIDType as Uuid
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """所有数据库模型共用的声明式基类。"""


metadata = Base.metadata


class User(Base):
    """账户基础资料；密码只保存带随机盐的派生哈希。"""
    __tablename__ = 'users'

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    username: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    password_hash: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    disabled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    is_admin: Mapped[bool] = mapped_column(server_default=text("false"))
    recovery_email: Mapped[str | None] = mapped_column(Text)
    active_limit: Mapped[int | None] = mapped_column(Integer)
    daily_limit: Mapped[int | None] = mapped_column(Integer)


users = User.__table__


class AccountCode(Base):
    """每个账户的每种用途仅一份未消费的验证码摘要。"""
    __tablename__ = "account_codes"
    user_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey("users.id", ondelete="CASCADE"), primary_key=True)
    purpose: Mapped[str] = mapped_column(Text, primary_key=True)
    digest: Mapped[str] = mapped_column(Text)
    email: Mapped[str] = mapped_column(Text)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


account_codes = AccountCode.__table__


class AdminAction(Base):
    """后台操作审计，仅保存操作者、目标、动作与时间。"""
    __tablename__ = "admin_actions"
    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    actor: Mapped[str] = mapped_column(Text)
    target: Mapped[str] = mapped_column(Text)
    action: Mapped[str] = mapped_column(Text)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)


admin_actions = AdminAction.__table__


class UserSession(Base):
    """可撤销的用户会话；数据库不保存原始访问令牌。"""
    __tablename__ = 'user_sessions'

    token_hash: Mapped[str] = mapped_column(Text, primary_key=True)
    user_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('users.id', ondelete='CASCADE'), nullable=False, index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)


user_sessions = UserSession.__table__


class UserPreferences(Base):
    """个人业务偏好与系统配置分开持久化。"""
    __tablename__ = 'user_preferences'

    user_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('users.id', ondelete='CASCADE'), primary_key=True)
    preferences: Mapped[Any] = mapped_column(JSONB, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


user_preferences = UserPreferences.__table__


class UserCredential(Base):
    """个人 API 凭据按用户、用途和服务商隔离。"""
    __tablename__ = "user_credentials"
    __table_args__ = (CheckConstraint("purpose IN ('analysis', 'search')", name="ck_user_credentials_purpose"),)
    user_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey("users.id", ondelete="CASCADE"), primary_key=True)
    purpose: Mapped[str] = mapped_column(Text, primary_key=True)
    provider: Mapped[str] = mapped_column(Text, primary_key=True)
    encrypted_key: Mapped[str] = mapped_column(Text, nullable=False, comment="绑定用户、服务商及用途的加密凭据，禁止明文。")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


user_credentials = UserCredential.__table__


class NewsItem(Base):
    __tablename__ = 'news_items'

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, nullable=False)
    owner_id: Mapped[UUID | None] = mapped_column(Uuid, ForeignKey('users.id'), nullable=True, index=True)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    url: Mapped[str] = mapped_column(Text, nullable=False)
    normalized_url: Mapped[str] = mapped_column(Text, nullable=False)
    channel: Mapped[str] = mapped_column(Text, nullable=False)
    source_id: Mapped[str] = mapped_column(Text, nullable=False)
    source_excerpt: Mapped[str] = mapped_column(Text, nullable=False)
    source_details: Mapped[Any] = mapped_column(JSONB, nullable=False, server_default='{}')
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    filter_status: Mapped[str] = mapped_column(Text, nullable=False)
    filter_reason: Mapped[str] = mapped_column(Text, nullable=False)
    tags: Mapped[Any] = mapped_column(JSONB, nullable=False)
    ai_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_run_id: Mapped[UUID | None] = mapped_column(
        Uuid, ForeignKey('processing_runs.id', ondelete='SET NULL'), nullable=True)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    purged_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        CheckConstraint("filter_status IN ('kept','excluded','insufficient','failed')", name='ck_news_filter_status'),
        Index('ix_news_items_last_seen_at', 'last_seen_at'),
        Index('ix_news_items_owner_last_seen', 'owner_id', 'last_seen_at'),
        Index('ix_news_items_filter_published', 'filter_status', 'published_at'),
    )


# 现有 Core 查询共用声明式模型生成的表对象，不重复定义表结构。
news_items = NewsItem.__table__


class CollectionObservation(Base):
    __tablename__ = 'collection_observations'

    run_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('processing_runs.id'), primary_key=True, nullable=False)
    position: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False, nullable=False)
    observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    content_hash: Mapped[str | None] = mapped_column(Text, nullable=True)
    news_item_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('news_items.id'), nullable=False)
    channel: Mapped[str] = mapped_column(Text, nullable=False)
    source_id: Mapped[str] = mapped_column(Text, nullable=False)
    source_details: Mapped[Any] = mapped_column(JSONB, nullable=False, server_default='{}')
    filter_status: Mapped[str] = mapped_column(Text, nullable=False)
    filter_reason: Mapped[str] = mapped_column(Text, nullable=False)
    tags: Mapped[Any] = mapped_column(JSONB, nullable=False)
    ai_summary: Mapped[str | None] = mapped_column(Text, nullable=True)

    __table_args__ = (
        CheckConstraint("filter_status IN ('kept','excluded','insufficient','failed')", name='ck_observation_filter_status'),
        Index('ix_collection_observations_news_item_id', 'news_item_id'),
        Index('ix_collection_observations_source_id', 'source_id'),
        Index('ix_observations_item_source_time', 'news_item_id', 'source_id', 'observed_at'),
        Index('ix_collection_observations_run_news', 'run_id', 'news_item_id'),
    )


collection_observations = CollectionObservation.__table__


class CollectionCategoryRelation(Base):
    """Idempotent run/article/title relation, independent of JSON display summaries."""
    __tablename__ = 'collection_category_relations'
    run_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('processing_runs.id', ondelete='CASCADE'), primary_key=True)
    news_item_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('news_items.id', ondelete='CASCADE'), primary_key=True)
    tag: Mapped[str] = mapped_column(String(191), primary_key=True)


collection_category_relations = CollectionCategoryRelation.__table__


class CollectionSourceObservation(Base):
    """One source observation per run/article/source, with idempotent upsert identity."""
    __tablename__ = 'collection_source_observations'
    run_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('processing_runs.id', ondelete='CASCADE'), primary_key=True)
    news_item_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('news_items.id', ondelete='CASCADE'), primary_key=True)
    source_id: Mapped[str] = mapped_column(String(191), primary_key=True)
    channel: Mapped[str] = mapped_column(String(32), nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    source_excerpt: Mapped[str] = mapped_column(Text, nullable=False)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    content_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    source_details: Mapped[Any] = mapped_column(JSONB, nullable=False, server_default='{}')


collection_source_observations = CollectionSourceObservation.__table__


class WorkflowCandidateReceipt(Base):
    """Commit proof for one Workflow candidate signature in a task run."""
    __tablename__ = 'workflow_candidate_receipts'
    run_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('processing_runs.id', ondelete='CASCADE'), primary_key=True)
    candidate_signature: Mapped[str] = mapped_column(String(64), primary_key=True)
    news_item_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('news_items.id', ondelete='CASCADE'), nullable=False)
    source_id: Mapped[str] = mapped_column(String(191), nullable=False)
    content_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    committed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


workflow_candidate_receipts = WorkflowCandidateReceipt.__table__


# 字段说明同时写入 MySQL，数据库查看工具可直接显示。
FIELD_COMMENTS = {'news_items': {'id': '用户范围内按规范化 URL 生成 UUID5；系统范围使用系统命名空间。',
                'title': '来源提供的标题。',
                'url': '来源提供的原始资讯链接，保留追踪参数和原始大小写。',
                'normalized_url': '统一规范化后的 URL：去 fragment 和追踪参数，保留路径大小写与业务参数；与归属共同确定身份。',
                'channel': '最近一次观察的采集渠道：newsnow、feed 或 opencli。',
                'source_id': '最近一次观察的配置来源 ID；不是资讯唯一身份。',
                'source_excerpt': '来源提供的最新非空摘要或描述；不是 AI 摘要。',
                'published_at': '来源提供的最新非空发布时间；未知为空，不使用采集时间代填。',
                'filter_status': '最近一次观察的筛选结果：kept 保留、excluded 排除、insufficient 信息不足、failed 筛选失败。',
                'filter_reason': '最近一次筛选判断的原因；执行错误的完整原因通过 trace_id 查询 Trace。',
                'tags': '累计命中的分类；同一资讯可属于多个分类，每轮分类保留在采集观察中。',
                'ai_summary': '最近一次筛选返回的 AI 摘要；未使用 AI 或未保留时可为空。',
                'last_run_id': '提供最近一次筛选结果的运行 ID；非空来源详情可能沿用更早来源。',
                'first_seen_at': '本站最早成功解析到该资讯的时间；既有无观察时间的数据沿用原记录时间。',
                'last_seen_at': '本站最近成功解析到该资讯的时间，不是最终入库时间。'},
 'collection_observations': {'run_id': '所属采集处理运行 ID。',
                             'position': '本轮统一候选列表的编号，从 1 开始。',
                             'observed_at': '本次来源数据开始统一解析的 UTC 时间；旧记录无法还原时为空。',
                             'content_hash': '本次来源正文归一空白后的 SHA256；无正文为空。只宜与同一资讯同一来源的非空值比较，不保存旧正文。',
                             'news_item_id': '关联完整资讯主表的身份 ID。',
                             'channel': '本次观察的采集渠道。',
                             'source_id': '本次观察的配置来源 ID。',
                             'filter_status': '本次筛选结果，和主表的当前结果可以不同；只保存通过筛选的资讯。',
                             'filter_reason': '本次筛选判断的原因。',
                             'tags': '本次筛选返回的标签。',
                             'ai_summary': '本次筛选返回的 AI 摘要，不是历史正文。'}}
for table in (news_items, collection_observations):
    for name, description in FIELD_COMMENTS[table.name].items():
        table.c[name].comment = description
    table.c.source_details.comment = '可选来源信息，仅保存实际提供的值；作者、排名、来源条目 ID 或版本说明。'


def _run_trace_id(context):
    from src.telemetry.tracing import trace_id
    return trace_id(context.get_current_parameters()["id"])


class ProcessingRun(Base):
    __tablename__ = 'processing_runs'

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, nullable=False)
    trace_id: Mapped[str] = mapped_column(String(32), nullable=False, default=_run_trace_id)
    owner_id: Mapped[UUID | None] = mapped_column(Uuid, ForeignKey('users.id'), nullable=True, index=True)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    execution_version: Mapped[int] = mapped_column(Integer, nullable=False)
    lease_expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    collected_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    config_snapshot: Mapped[Any] = mapped_column(JSONB, nullable=False)
    summary: Mapped[Any] = mapped_column(JSONB, nullable=False)
    source_results: Mapped[Any] = mapped_column(JSONB, nullable=False, server_default='[]')
    source_failures: Mapped[Any] = mapped_column(JSONB, nullable=False, server_default='[]')

    __table_args__ = (
        CheckConstraint("status IN ('queued','running','paused','success','partial','failed','cancelled')", name='ck_processing_run_status'),
    )


processing_runs = ProcessingRun.__table__


class ReportReview(Base):
    """个人复核按父任务继承归属，结果版本变化后不沿用旧判定。"""
    __tablename__ = 'report_reviews'

    run_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('processing_runs.id', ondelete='CASCADE'), primary_key=True)
    result_hash: Mapped[str] = mapped_column(Text, primary_key=True)
    verdicts: Mapped[Any] = mapped_column(JSONB, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


report_reviews = ReportReview.__table__


class ReportArchive(Base):
    """任务删除前冻结的报告 HTML；任务可移除而报告仍按原任务 ID 读取。"""
    __tablename__ = 'report_archives'

    run_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, nullable=False)
    owner_id: Mapped[UUID | None] = mapped_column(
        Uuid, ForeignKey('users.id', ondelete='CASCADE'), nullable=True, index=True)
    html: Mapped[str] = mapped_column(Text, nullable=False)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


report_archives = ReportArchive.__table__


class ProcessingError(Base):
    __tablename__ = 'processing_errors'
    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    run_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('processing_runs.id'), index=True)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    stage: Mapped[str] = mapped_column(Text)
    source_id: Mapped[str | None] = mapped_column(Text)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, server_default='1')
    error_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default='1')
    trace_id: Mapped[str] = mapped_column(String(32), nullable=False)
    error_code: Mapped[str] = mapped_column(String(64), nullable=False, server_default="UNKNOWN_ERROR")


processing_errors = ProcessingError.__table__


class TaskOutbox(Base):
    __tablename__ = 'task_outbox'

    run_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('processing_runs.id'), primary_key=True, comment='待投递运行的身份，与任务记录同一事务创建。', nullable=False)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, comment='允许再次投递的时间。')
    pending_since: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now(), comment='本轮等待领取的起点，投递不重置，显式恢复或租约回收时重置。')
    workflow: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True), nullable=True)
    dispatch_count: Mapped[int] = mapped_column(Integer, nullable=False, comment='投递尝试次数，包括发送失败。')
    dispatch_attempts: Mapped[int] = mapped_column(Integer, nullable=False, server_default='0', comment='本轮投递尝试次数，显式恢复时归零，租约回收不归零。')
    last_dispatched_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), comment='最近一次尝试发送到 Redis 的时间。', nullable=True)
    delivery_failed: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="false")

    __table_args__ = (
        Index('ix_task_outbox_available_at', 'available_at'),
    )


task_outbox = TaskOutbox.__table__


run_notification_outbox = Table(
    "run_notification_outbox", metadata,
    Column("run_id", Uuid, ForeignKey("processing_runs.id", ondelete="CASCADE"), primary_key=True),
    Column("execution_version", Integer, primary_key=True),
    Column("status", Text, nullable=False),
    Column("available_at", DateTime(timezone=True), nullable=False, index=True),
    Column("attempts", Integer, nullable=False, server_default="0"),
)


class AnalysisSession(Base):
    __tablename__ = 'analysis_sessions'

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, nullable=False)
    run_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('processing_runs.id'), nullable=False, unique=True)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    next_turn: Mapped[int] = mapped_column(Integer, nullable=False)
    resume_count: Mapped[int] = mapped_column(Integer, nullable=False)
    no_progress: Mapped[int] = mapped_column(Integer, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    deadline_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    termination_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    context_summary: Mapped[str] = mapped_column(Text, nullable=False)
    evidence: Mapped[Any] = mapped_column(JSONB, nullable=False)
    usage: Mapped[Any] = mapped_column(JSONB, nullable=False)
    final_result: Mapped[Any | None] = mapped_column(JSONB, nullable=True)
    plan_state: Mapped[Any | None] = mapped_column(JSONB, nullable=True)

    __table_args__ = (
        CheckConstraint("status IN ('running','paused','success','partial','failed','cancelled')", name='ck_analysis_status'),
    )


analysis_sessions = AnalysisSession.__table__


class AnalysisMessage(Base):
    __tablename__ = 'analysis_messages'

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, nullable=False)
    session_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('analysis_sessions.id'), nullable=False, index=True)
    turn_id: Mapped[UUID | None] = mapped_column(Uuid, nullable=True)
    sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    role: Mapped[str] = mapped_column(Text, nullable=False)
    content: Mapped[Any] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        UniqueConstraint('session_id', 'sequence', name='uq_analysis_message_sequence'),
    )


analysis_messages = AnalysisMessage.__table__


class AnalysisModelCall(Base):
    __tablename__ = 'analysis_model_calls'

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, nullable=False)
    session_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('analysis_sessions.id'), nullable=False, index=True)
    turn_id: Mapped[UUID] = mapped_column(Uuid, nullable=False)
    execution_version: Mapped[int] = mapped_column(Integer, nullable=False)
    model: Mapped[str | None] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    request: Mapped[Any] = mapped_column(JSONB, nullable=False)
    response: Mapped[str | None] = mapped_column(Text, nullable=True)
    usage: Mapped[Any] = mapped_column(JSONB, nullable=False)
    reserved_tokens: Mapped[int] = mapped_column(Integer, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    retry_class: Mapped[str | None] = mapped_column(Text, nullable=True)
    trace_id: Mapped[str | None] = mapped_column(String(32), nullable=True)

    __table_args__ = (
        CheckConstraint("status IN ('running','success','invalid','failed','interrupted')", name='ck_analysis_model_status'),
    )


analysis_model_calls = AnalysisModelCall.__table__


class AnalysisToolCall(Base):
    __tablename__ = 'analysis_tool_calls'

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, nullable=False)
    session_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('analysis_sessions.id'), nullable=False, index=True)
    turn_id: Mapped[UUID] = mapped_column(Uuid, nullable=False)
    model_call_id: Mapped[UUID] = mapped_column(Uuid, ForeignKey('analysis_model_calls.id'), nullable=False)
    position: Mapped[int] = mapped_column(Integer, nullable=False)
    task_id: Mapped[str | None] = mapped_column(Text, nullable=True)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    tool_version: Mapped[str] = mapped_column(Text, nullable=False, server_default='1')
    arguments: Mapped[Any] = mapped_column(JSONB, nullable=False)
    idempotency_key: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False)
    execution_version: Mapped[int | None] = mapped_column(Integer, nullable=True)
    attempt_id: Mapped[UUID | None] = mapped_column(Uuid, nullable=True)
    reused: Mapped[int] = mapped_column(Integer, nullable=False)
    result: Mapped[Any | None] = mapped_column(JSONB, nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    trace_id: Mapped[str | None] = mapped_column(String(32), nullable=True)

    __table_args__ = (
        UniqueConstraint('session_id', 'turn_id', 'position', name='uq_analysis_tool_position'),
        Index('ix_analysis_tool_cache', 'session_id', 'idempotency_key', 'status'),
        CheckConstraint("status IN ('pending','running','success','failed')", name='ck_analysis_tool_status'),
    )


analysis_tool_calls = AnalysisToolCall.__table__


user_feeds = Table("user_feeds", metadata,
    Column("id", Uuid, primary_key=True),
    Column("user_id", Uuid, ForeignKey("users.id", ondelete="CASCADE"), nullable=False),
    Column("name", Text, nullable=False), Column("url", Text, nullable=False),
    Column("verified_at", DateTime(timezone=True), nullable=False),
    UniqueConstraint("user_id", "url"))

user_devices = Table("user_devices", metadata,
    Column("id", Uuid, primary_key=True),
    Column("user_id", Uuid, ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True),
    Column("client_id", Text),
    Column("name", Text, nullable=False), Column("digest", Text, unique=True, nullable=False),
    Column("capabilities", JSONB, nullable=False), Column("authorized", JSONB, nullable=False),
    Column("login_status", JSONB, nullable=False, server_default="{}"),
    Column("connection_diagnostics", JSONB, nullable=False, server_default="{}"),
    Column("checked_at", DateTime(timezone=True)),
    Column("seen_at", DateTime(timezone=True)),
    UniqueConstraint("user_id", "client_id", name="uq_user_devices_user_client"))

device_connection_events = Table("device_connection_events", metadata,
    Column("device_id", Uuid, ForeignKey("user_devices.id", ondelete="CASCADE"), primary_key=True),
    Column("event_id", Uuid, primary_key=True),
    Column("trace_id", String(32), nullable=False),
    Column("first_at", DateTime(timezone=True), nullable=False),
    Column("last_at", DateTime(timezone=True), nullable=False),
    Column("attempts", Integer, nullable=False),
    Column("received_at", DateTime(timezone=True), nullable=False),
    Index("ix_device_connection_events_last_at", "device_id", "last_at"))


device_pairings = Table("device_pairings", metadata,
    Column("id", Uuid, primary_key=True),
    Column("secret_hash", Text, nullable=False),
    Column("client_id", Text, nullable=False),
    Column("name", Text, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("expires_at", DateTime(timezone=True), nullable=False, index=True),
    Column("approved_by", Uuid, ForeignKey("users.id", ondelete="CASCADE")),
    Column("approved_at", DateTime(timezone=True)),
    Column("claimed_at", DateTime(timezone=True)))

device_jobs = Table("device_jobs", metadata,
    Column("id", Uuid, primary_key=True),
    Column("device_id", Uuid, ForeignKey("user_devices.id", ondelete="CASCADE"), nullable=False, index=True),
    Column("run_id", Uuid, ForeignKey("processing_runs.id", ondelete="CASCADE"), nullable=False),
    Column("version", Integer, nullable=False), Column("key", Text, nullable=False),
    Column("capability", Text, nullable=False), Column("query", Text),
    Column("item_limit", Integer, nullable=False), Column("expires_at", DateTime(timezone=True), nullable=False),
    Column("cursor", JSONB), Column("claim", Uuid), Column("result", JSONB),
    UniqueConstraint("run_id", "key"))

from src.db.mysql import configure_metadata
configure_metadata(metadata)
