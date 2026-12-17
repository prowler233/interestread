"""任务可删除：业务资讯/事件与任务解耦，并归档删除前的报告。"""
from alembic import op
import sqlalchemy as sa

revision = "20261216_28"
down_revision = "20261216_27"
branch_labels = depends_on = None


def _drop_processing_run_fk(table, column):
    # 历史库与全新 Alembic 建库的约束名可能不同，按实际引用列安全删除。
    op.execute(sa.text(f"""
        DO $$
        DECLARE item record;
        BEGIN
            FOR item IN
                SELECT conname FROM pg_constraint
                WHERE conrelid = '{table}'::regclass AND contype = 'f'
                  AND confrelid = 'processing_runs'::regclass
                  AND pg_get_constraintdef(oid) LIKE '%({column}) REFERENCES processing_runs%'
            LOOP
                EXECUTE format('ALTER TABLE {table} DROP CONSTRAINT %I', item.conname);
            END LOOP;
        END $$;
    """))


def upgrade():
    op.alter_column("news_items", "last_run_id", existing_type=sa.Uuid(), nullable=True)
    _drop_processing_run_fk("news_items", "last_run_id")
    op.create_foreign_key("fk_news_last_run", "news_items", "processing_runs",
                          ["last_run_id"], ["id"], ondelete="SET NULL")
    op.alter_column("event_news", "run_id", existing_type=sa.Uuid(), nullable=True)
    _drop_processing_run_fk("event_news", "run_id")
    op.create_foreign_key("event_news_run_id_fkey", "event_news", "processing_runs",
                          ["run_id"], ["id"], ondelete="SET NULL")
    op.create_table(
        "report_archives",
        sa.Column("run_id", sa.Uuid(), primary_key=True),
        sa.Column("owner_id", sa.Uuid(), sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=True),
        sa.Column("html", sa.Text(), nullable=False),
        sa.Column("generated_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index("ix_report_archives_owner_id", "report_archives", ["owner_id"])


def downgrade():
    op.drop_index("ix_report_archives_owner_id", table_name="report_archives")
    op.drop_table("report_archives")
    _drop_processing_run_fk("event_news", "run_id")
    op.create_foreign_key("event_news_run_id_fkey", "event_news", "processing_runs",
                          ["run_id"], ["id"])
    op.alter_column("event_news", "run_id", existing_type=sa.Uuid(), nullable=False)
    _drop_processing_run_fk("news_items", "last_run_id")
    op.create_foreign_key("fk_news_last_run", "news_items", "processing_runs",
                          ["last_run_id"], ["id"])
    op.alter_column("news_items", "last_run_id", existing_type=sa.Uuid(), nullable=False)
