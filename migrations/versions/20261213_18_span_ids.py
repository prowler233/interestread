"""关联处理错误、模型与工具调用的实际追踪跨度，历史记录允许为空。"""
from alembic import op
import sqlalchemy as sa

revision = "20261213_18"
down_revision = "20261212_17"
branch_labels = None
depends_on = None

TABLES = ("processing_errors", "analysis_model_calls", "analysis_tool_calls")


def upgrade():
    for table in TABLES:
        op.add_column(table, sa.Column("span_id", sa.Text(), nullable=True))


def downgrade():
    for table in reversed(TABLES):
        op.drop_column(table, "span_id")
