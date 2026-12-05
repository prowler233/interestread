"""增加按用户、用途和服务商隔离的加密 API 凭据。"""
from alembic import op
import sqlalchemy as sa

revision = "20261204_16"
down_revision = "20261202_15"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table("user_credentials",
        sa.Column("user_id", sa.Uuid(), sa.ForeignKey("users.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("purpose", sa.Text(), primary_key=True),
        sa.Column("provider", sa.Text(), primary_key=True),
        sa.Column("encrypted_key", sa.Text(), nullable=False, comment="绑定用户、服务商及用途的加密凭据，禁止明文。"),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("purpose IN ('analysis', 'search')", name="ck_user_credentials_purpose"))


def downgrade():
    # 不隐式销毁已经保存的个人凭据。
    if op.get_bind().execute(sa.text("SELECT EXISTS (SELECT 1 FROM user_credentials)")).scalar():
        raise RuntimeError("存在用户凭据，禁止降级删除")
    op.drop_table("user_credentials")
