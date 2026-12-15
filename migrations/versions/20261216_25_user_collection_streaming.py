"""非 AI 采集迁移本机与流式过滤入库：备份并清理历史 pending 状态。

迁移前把 pending 的资讯主表和观察表内容分别保存到
migration_25_news_items_pending_backup / migration_25_collection_observations_pending_backup。
有历史非 pending 观察的资讯恢复为最近一次有效筛选状态；仅有 pending 且没有任何
事件引用的资讯删除，仍被事件引用的保留为 failed 并清空正文。已有有效资讯、观察、
事件和 event_news 关联不改写。新写入按 run_id + news_item_id 做应用层幂等
（见 save_kept_batch），历史多来源观察继续保留，因此不添加会破坏历史的唯一约束。
"""
from alembic import op
import sqlalchemy as sa

revision = "20261216_25"
down_revision = "20261215_24"
branch_labels = depends_on = None

NEWS_COLUMNS = [
    "id", "owner_id", "normalized_url", "title", "url", "channel", "source_id", "source_item_id",
    "source_excerpt", "content", "author", "published_at", "rank", "source_position",
    "source_updated_at", "version_summary", "filter_status", "filter_reason", "tags",
    "ai_summary", "last_run_id", "first_seen_at", "last_seen_at", "purged_at",
]


def upgrade():
    op.execute(sa.text(
        "CREATE TABLE IF NOT EXISTS migration_25_news_items_pending_backup AS "
        "SELECT * FROM news_items WHERE filter_status = 'pending'"))
    op.execute(sa.text(
        "CREATE TABLE IF NOT EXISTS migration_25_collection_observations_pending_backup AS "
        "SELECT * FROM collection_observations WHERE filter_status = 'pending'"))
    # 先恢复曾被 pending 覆盖但仍有历史有效观察的资讯主表状态。
    op.execute(sa.text("""
        UPDATE news_items n
        SET filter_status = x.filter_status, filter_reason = x.filter_reason,
            tags = x.tags, ai_summary = x.ai_summary, last_run_id = x.run_id
        FROM (
            SELECT DISTINCT ON (o.news_item_id)
                o.news_item_id, o.run_id, o.filter_status, o.filter_reason, o.tags, o.ai_summary
            FROM collection_observations o
            WHERE o.filter_status <> 'pending'
            ORDER BY o.news_item_id, o.run_id DESC, o.position DESC
        ) x
        WHERE n.id = x.news_item_id AND n.filter_status = 'pending'
    """))
    op.execute(sa.text("DELETE FROM collection_observations WHERE filter_status = 'pending'"))
    op.execute(sa.text("""
        DELETE FROM news_items n
        WHERE n.filter_status = 'pending'
          AND NOT EXISTS (SELECT 1 FROM collection_observations o WHERE o.news_item_id = n.id)
          AND NOT EXISTS (SELECT 1 FROM events e WHERE e.seed_news_id = n.id)
          AND NOT EXISTS (SELECT 1 FROM event_news en WHERE en.news_item_id = n.id)
    """))
    op.execute(sa.text("""
        UPDATE news_items
        SET filter_status = 'failed', filter_reason = '迁移：清理未完成的采集中 pending 记录',
            tags = '[]'::jsonb, ai_summary = NULL, content = '', source_excerpt = '',
            version_summary = ''
        WHERE filter_status = 'pending'
    """))
    op.execute(sa.text("ALTER TABLE news_items DROP CONSTRAINT IF EXISTS ck_news_filter_status"))
    op.execute(sa.text("ALTER TABLE collection_observations DROP CONSTRAINT IF EXISTS ck_observation_filter_status"))
    op.create_check_constraint("ck_news_filter_status", "news_items",
                               "filter_status IN ('kept','excluded','insufficient','failed')")
    op.create_check_constraint("ck_observation_filter_status", "collection_observations",
                               "filter_status IN ('kept','excluded','insufficient','failed')")
    op.execute(sa.text(
        "CREATE INDEX IF NOT EXISTS ix_collection_observations_run_news "
        "ON collection_observations (run_id, news_item_id)"))
    op.execute(sa.text(
        "COMMENT ON COLUMN news_items.filter_status IS "
        "'最近一次观察的筛选结果：kept 保留、excluded 排除、insufficient 信息不足、failed 筛选失败。'"))
    op.execute(sa.text(
        "COMMENT ON COLUMN collection_observations.filter_status IS "
        "'本次筛选结果，和主表的当前结果可以不同；只保存通过筛选的资讯。'"))


def downgrade():
    op.execute(sa.text("ALTER TABLE news_items DROP CONSTRAINT IF EXISTS ck_news_filter_status"))
    op.execute(sa.text("ALTER TABLE collection_observations DROP CONSTRAINT IF EXISTS ck_observation_filter_status"))
    op.execute(sa.text(
        "DO $$ BEGIN "
        "IF to_regclass('migration_25_news_items_pending_backup') IS NOT NULL THEN "
        "INSERT INTO news_items (" + ", ".join(NEWS_COLUMNS) + ") "
        "SELECT " + ", ".join(NEWS_COLUMNS) + " FROM migration_25_news_items_pending_backup "
        "ON CONFLICT (id) DO NOTHING; END IF; END $$"))
    op.execute(sa.text(
        "DO $$ BEGIN "
        "IF to_regclass('migration_25_collection_observations_pending_backup') IS NOT NULL THEN "
        "INSERT INTO collection_observations SELECT * FROM migration_25_collection_observations_pending_backup "
        "ON CONFLICT (run_id, position) DO NOTHING; END IF; END $$"))
    op.execute(sa.text("DROP INDEX IF EXISTS ix_collection_observations_run_news"))
    op.create_check_constraint("ck_news_filter_status", "news_items",
                               "filter_status IN ('kept','excluded','insufficient','failed','pending')")
    op.create_check_constraint("ck_observation_filter_status", "collection_observations",
                               "filter_status IN ('kept','excluded','insufficient','failed','pending')")
