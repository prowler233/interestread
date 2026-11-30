"""为投递等待设置持久化起点，保留已有任务的等待时间。"""
from alembic import op
import sqlalchemy as sa

revision = "20261130_11"
down_revision = "20261129_10"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("task_outbox", sa.Column("pending_since", sa.DateTime(timezone=True),
        nullable=True, comment="本轮等待领取的起点，投递不重置，显式恢复或租约回收时重置。"))
    op.execute("UPDATE task_outbox SET pending_since = processing_runs.started_at "
               "FROM processing_runs WHERE processing_runs.id = task_outbox.run_id")
    op.alter_column("task_outbox", "pending_since", nullable=False, server_default=sa.func.now())
    op.add_column("task_outbox", sa.Column("dispatch_attempts", sa.Integer(), nullable=False,
        server_default="0", comment="本轮投递尝试次数，显式恢复时归零，租约回收不归零。"))
    op.execute("UPDATE task_outbox SET dispatch_attempts = dispatch_count")


def downgrade():
    op.drop_column("task_outbox", "dispatch_attempts")
    op.drop_column("task_outbox", "pending_since")
