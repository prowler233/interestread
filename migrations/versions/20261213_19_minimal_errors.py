"""长期错误只保留五项，清理专用于链路关联的列。"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "20261213_19"
down_revision = "20261213_18"
branch_labels = None
depends_on = None

ERRORS = "processing_errors"
CALLS = ("analysis_model_calls", "analysis_tool_calls")


def upgrade():
    # 保留原来用 key 细分的运行阶段，不把来源查询文本写入阶段。
    op.execute("UPDATE processing_errors SET stage = key WHERE stage = 'run' AND key <> ''")
    op.drop_index("ix_processing_errors_run_id", table_name=ERRORS)
    for name in ("id", "source_id", "item_positions", "attempts", "http_status", "key", "span_id"):
        op.drop_column(ERRORS, name)
    # 历史记录若出现键冲突，整个迁移回滚，不合并或删除历史错误。
    op.create_primary_key("processing_errors_pkey", ERRORS, ["run_id", "occurred_at", "stage", "error_type"])
    for table in CALLS:
        op.drop_column(table, "span_id")


def downgrade():
    # 只能还原结构，已移除的明细不再可用。
    op.drop_constraint("processing_errors_pkey", ERRORS, type_="primary")
    op.add_column(ERRORS, sa.Column("id", sa.Uuid(), server_default=sa.text("gen_random_uuid()"), nullable=False))
    op.create_primary_key("processing_errors_pkey", ERRORS, ["id"])
    op.create_index("ix_processing_errors_run_id", ERRORS, ["run_id"])
    op.add_column(ERRORS, sa.Column("source_id", sa.Text()))
    op.add_column(ERRORS, sa.Column("http_status", sa.Integer()))
    op.add_column(ERRORS, sa.Column("item_positions", JSONB(), server_default="[]", nullable=False))
    op.add_column(ERRORS, sa.Column("attempts", sa.Integer(), server_default="1", nullable=False))
    op.add_column(ERRORS, sa.Column("key", sa.Text(), server_default="", nullable=False))
    op.execute("UPDATE processing_errors SET key = stage, stage = 'run' WHERE stage NOT IN "
               "('fetch','parse','search','filter','enrich','statistics','store','run')")
    for name in ("id", "item_positions", "attempts", "key"):
        op.alter_column(ERRORS, name, server_default=None)
    for table in (ERRORS, *CALLS):
        op.add_column(table, sa.Column("span_id", sa.Text()))
