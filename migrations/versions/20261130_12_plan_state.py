"""在分析检查点中保存版本化 DAG、子任务结果和证据复核。"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "20261130_12"
down_revision = "20261130_11"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("analysis_sessions", sa.Column("plan_state", JSONB, nullable=True))
    op.add_column("analysis_tool_calls", sa.Column("task_id", sa.Text, nullable=True))


def downgrade():
    op.drop_column("analysis_tool_calls", "task_id")
    op.drop_column("analysis_sessions", "plan_state")
