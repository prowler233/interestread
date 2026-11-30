"""工具版本、执行令牌及同一逻辑操作的唯一运行约束。"""
from alembic import op
import sqlalchemy as sa


revision = "20261129_10"
down_revision = "20261129_09"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("analysis_tool_calls", sa.Column("tool_version", sa.Text(), nullable=False, server_default="1"))
    op.add_column("analysis_tool_calls", sa.Column("execution_version", sa.Integer()))
    op.add_column("analysis_tool_calls", sa.Column("attempt_id", sa.Uuid()))
    # 旧版本本就顺序执行工具，此约束防止新版本的并发调用重复领取同一操作。
    op.create_index("uq_analysis_tool_running_key", "analysis_tool_calls", ["session_id", "idempotency_key"],
                    unique=True, postgresql_where=sa.text("status = 'running'"))


def downgrade():
    op.drop_index("uq_analysis_tool_running_key", table_name="analysis_tool_calls")
    for column in ("attempt_id", "execution_version", "tool_version"):
        op.drop_column("analysis_tool_calls", column)
