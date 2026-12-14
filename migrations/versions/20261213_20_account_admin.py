"""账户权限、已验证的恢复邮箱、个人任务额度与管理操作记录。"""
import sqlalchemy as sa
from alembic import op

revision = "20261213_20"
down_revision = "20261213_19"
branch_labels = depends_on = None


def upgrade():
    op.add_column("users", sa.Column("is_admin", sa.Boolean(), nullable=False, server_default=sa.false()))
    op.add_column("users", sa.Column("recovery_email", sa.Text()))
    for field in ("active_limit", "daily_limit"):
        op.add_column("users", sa.Column(field, sa.Integer()))
    op.create_table("account_codes",
        sa.Column("user_id", sa.Uuid(), sa.ForeignKey("users.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("purpose", sa.Text(), primary_key=True),
        sa.Column("digest", sa.Text(), nullable=False),
        sa.Column("email", sa.Text(), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False))
    op.create_table("admin_actions",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("actor", sa.Text(), nullable=False),
        sa.Column("target", sa.Text(), nullable=False),
        sa.Column("action", sa.Text(), nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False, index=True))


def downgrade():
    if op.get_bind().scalar(sa.text("""
        SELECT EXISTS (SELECT 1 FROM users WHERE is_admin OR recovery_email IS NOT NULL
            OR active_limit IS NOT NULL OR daily_limit IS NOT NULL)
        OR EXISTS (SELECT 1 FROM admin_actions) OR EXISTS (SELECT 1 FROM account_codes)
    """)):
        raise RuntimeError("存在权限、恢复或审计数据，请先备份并处理后再降级")
    op.drop_table("admin_actions")
    op.drop_table("account_codes")
    for field in ("daily_limit", "active_limit", "recovery_email", "is_admin"):
        op.drop_column("users", field)
