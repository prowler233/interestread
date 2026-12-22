"""保留安全的业务错误分类，使错误提示不依赖诊断服务在线。"""
from alembic import op
import sqlalchemy as sa

revision = "20261220_39"
down_revision = "20261218_38"
branch_labels = depends_on = None


def upgrade():
    op.add_column("processing_errors", sa.Column("error_code", sa.String(64), nullable=False, server_default="UNKNOWN_ERROR"))


def downgrade():
    op.drop_column("processing_errors", "error_code")
