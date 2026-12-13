"""保存归属于个人分析任务的复核结果。"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "20261212_17"
down_revision = "20261204_16"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table("report_reviews",
        sa.Column("run_id", sa.Uuid(), sa.ForeignKey("processing_runs.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("result_hash", sa.Text(), primary_key=True),
        sa.Column("verdicts", JSONB(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False))


def downgrade():
    if op.get_bind().execute(sa.text("SELECT EXISTS (SELECT 1 FROM report_reviews)")).scalar():
        raise RuntimeError("存在报告复核记录，禁止直接降级删除")
    op.drop_table("report_reviews")
