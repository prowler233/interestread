"""将个人偏好补齐为用户表中的中性初值，不再继承服务端个人配置。"""
from alembic import op
import sqlalchemy as sa

revision = "20261202_15"
down_revision = "20261201_14"
branch_labels = None
depends_on = None


def upgrade():
    op.execute(sa.text("""
        INSERT INTO user_preferences (user_id, preferences, updated_at)
        SELECT id, '{"default_task_type":"agent","source_ids":[],"keyword":{"include":[],"exclude":[]}}'::jsonb,
               CURRENT_TIMESTAMP FROM users
        ON CONFLICT (user_id) DO UPDATE SET preferences =
            '{"default_task_type":"agent","source_ids":[],"keyword":{"include":[],"exclude":[]}}'::jsonb
            || jsonb_strip_nulls(user_preferences.preferences)
    """))


def downgrade():
    # 无结构回退；保留用户已经保存的设置，不推测哪些值曾经继承自文件。
    pass
