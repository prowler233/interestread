"""移除已停用的 SimHash 近似去重字段。"""
from alembic import op
import sqlalchemy as sa

revision = "20261218_37"
down_revision = "20261218_36"
branch_labels = depends_on = None


def upgrade():
    # IF EXISTS 方便在已手工清理过该列的库上安全重跑迁移。
    op.execute("ALTER TABLE news_items DROP COLUMN IF EXISTS simhash")


def downgrade():
    # 近似去重已永久停用；降级只恢复列结构，历史指纹不可恢复。
    op.add_column("news_items", sa.Column("simhash", sa.String(length=16), nullable=True))
