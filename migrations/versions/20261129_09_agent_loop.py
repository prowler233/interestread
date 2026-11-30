"""持久化分析会话、模型调用尝试、顺序消息和工具执行检查点。"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "20261129_09"
down_revision = "20261122_08"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table("analysis_sessions",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("run_id", sa.Uuid(), sa.ForeignKey("processing_runs.id"), nullable=False, unique=True),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("next_turn", sa.Integer(), nullable=False),
        sa.Column("resume_count", sa.Integer(), nullable=False),
        sa.Column("no_progress", sa.Integer(), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("deadline_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("termination_reason", sa.Text()),
        sa.Column("context_summary", sa.Text(), nullable=False),
        sa.Column("evidence", JSONB(), nullable=False),
        sa.Column("usage", JSONB(), nullable=False),
        sa.Column("final_result", JSONB()),
        sa.CheckConstraint("status IN ('running','success','partial','failed','cancelled')", name="ck_analysis_status"))
    op.create_table("analysis_messages",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("session_id", sa.Uuid(), sa.ForeignKey("analysis_sessions.id"), nullable=False),
        sa.Column("turn_id", sa.Uuid()),
        sa.Column("sequence", sa.Integer(), nullable=False),
        sa.Column("role", sa.Text(), nullable=False),
        sa.Column("content", JSONB(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.UniqueConstraint("session_id", "sequence", name="uq_analysis_message_sequence"))
    op.create_index("ix_analysis_messages_session_id", "analysis_messages", ["session_id"])
    op.create_table("analysis_model_calls",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("session_id", sa.Uuid(), sa.ForeignKey("analysis_sessions.id"), nullable=False),
        sa.Column("turn_id", sa.Uuid(), nullable=False),
        sa.Column("execution_version", sa.Integer(), nullable=False),
        sa.Column("model", sa.Text()),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("request", JSONB(), nullable=False),
        sa.Column("response", sa.Text()),
        sa.Column("usage", JSONB(), nullable=False),
        sa.Column("reserved_tokens", sa.Integer(), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("duration_ms", sa.Integer()),
        sa.Column("error_type", sa.Text()),
        sa.CheckConstraint("status IN ('running','success','invalid','failed','interrupted')", name="ck_analysis_model_status"))
    op.create_index("ix_analysis_model_calls_session_id", "analysis_model_calls", ["session_id"])
    op.create_table("analysis_tool_calls",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("session_id", sa.Uuid(), sa.ForeignKey("analysis_sessions.id"), nullable=False),
        sa.Column("turn_id", sa.Uuid(), nullable=False),
        sa.Column("model_call_id", sa.Uuid(), sa.ForeignKey("analysis_model_calls.id"), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("arguments", JSONB(), nullable=False),
        sa.Column("idempotency_key", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("reused", sa.Integer(), nullable=False),
        sa.Column("result", JSONB()),
        sa.Column("started_at", sa.DateTime(timezone=True)),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("duration_ms", sa.Integer()),
        sa.Column("error_type", sa.Text()),
        sa.UniqueConstraint("session_id", "turn_id", "position", name="uq_analysis_tool_position"),
        sa.CheckConstraint("status IN ('pending','running','success','failed')", name="ck_analysis_tool_status"))
    op.create_index("ix_analysis_tool_calls_session_id", "analysis_tool_calls", ["session_id"])
    op.create_index("ix_analysis_tool_cache", "analysis_tool_calls", ["session_id", "idempotency_key", "status"])


def downgrade():
    for table in ("analysis_tool_calls", "analysis_model_calls", "analysis_messages", "analysis_sessions"):
        op.drop_table(table)
