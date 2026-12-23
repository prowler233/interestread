"""Durable idempotent Workflow relations for kept categories and sources."""
from alembic import op
from sqlalchemy import text
import json

revision = "mysql_20261223_01"
down_revision = "mysql_20261222_01"
branch_labels = None
depends_on = None


def upgrade():
    connection = op.get_bind()
    connection.exec_driver_sql(
        "CREATE TABLE IF NOT EXISTS collection_category_relations ("
        "run_id CHAR(32) NOT NULL, news_item_id CHAR(32) NOT NULL, tag VARCHAR(191) NOT NULL, "
        "PRIMARY KEY (run_id, news_item_id, tag), "
        "FOREIGN KEY(run_id) REFERENCES processing_runs (id) ON DELETE CASCADE, "
        "FOREIGN KEY(news_item_id) REFERENCES news_items (id) ON DELETE CASCADE"
        ") ENGINE=InnoDB CHARSET=utf8mb4 COLLATE utf8mb4_0900_as_cs"
    )
    connection.exec_driver_sql(
        "CREATE TABLE IF NOT EXISTS collection_source_observations ("
        "run_id CHAR(32) NOT NULL, news_item_id CHAR(32) NOT NULL, source_id VARCHAR(191) NOT NULL, "
        "channel VARCHAR(32) NOT NULL, title LONGTEXT NOT NULL, source_excerpt LONGTEXT NOT NULL, "
        "observed_at DATETIME(6) NOT NULL, content_hash VARCHAR(64), "
        "source_details JSON NOT NULL DEFAULT ('{}'), "
        "PRIMARY KEY (run_id, news_item_id, source_id), "
        "FOREIGN KEY(run_id) REFERENCES processing_runs (id) ON DELETE CASCADE, "
        "FOREIGN KEY(news_item_id) REFERENCES news_items (id) ON DELETE CASCADE"
        ") ENGINE=InnoDB CHARSET=utf8mb4 COLLATE utf8mb4_0900_as_cs"
    )
    connection.execute(text(
        "INSERT IGNORE INTO collection_category_relations (run_id, news_item_id, tag) "
        "SELECT o.run_id, o.news_item_id, t.tag FROM collection_observations o "
        "JOIN JSON_TABLE(CAST(o.tags AS JSON), '$[*]' COLUMNS (tag VARCHAR(191) PATH '$')) t "
        "WHERE o.filter_status = 'kept'"
    ))
    connection.execute(text(
        "INSERT INTO collection_source_observations "
        "(run_id, news_item_id, source_id, channel, title, source_excerpt, observed_at, content_hash, source_details) "
        "SELECT o.run_id, o.news_item_id, o.source_id, o.channel, n.title, n.source_excerpt, "
        "COALESCE(o.observed_at, n.last_seen_at), o.content_hash, o.source_details "
        "FROM collection_observations o JOIN news_items n ON n.id = o.news_item_id "
        "WHERE o.filter_status = 'kept' "
        "ON DUPLICATE KEY UPDATE channel = VALUES(channel), title = VALUES(title), "
        "source_excerpt = VALUES(source_excerpt), "
        "observed_at = GREATEST(collection_source_observations.observed_at, VALUES(observed_at)), "
        "content_hash = COALESCE(VALUES(content_hash), collection_source_observations.content_hash), "
        "source_details = JSON_MERGE_PATCH(collection_source_observations.source_details, VALUES(source_details))"
    ))

    # Older runs could have kept observations for the same article at multiple
    # positions. Preserve their tags and source rows, then retain one run/article row.
    duplicates = connection.execute(text(
        "SELECT run_id, news_item_id, MIN(position) AS keep_position "
        "FROM collection_observations WHERE filter_status = 'kept' "
        "GROUP BY run_id, news_item_id HAVING COUNT(*) > 1"
    )).mappings().all()
    for group in duplicates:
        rows = connection.execute(text(
            "SELECT position, tags FROM collection_observations "
            "WHERE run_id = :run_id AND news_item_id = :news_item_id AND filter_status = 'kept' "
            "ORDER BY position"
        ), {"run_id": group["run_id"], "news_item_id": group["news_item_id"]}).mappings().all()
        tags = []
        for row in rows:
            raw = row["tags"]
            values = json.loads(raw) if isinstance(raw, str) else (raw or [])
            tags.extend(value for value in values if value not in tags)
        connection.execute(text(
            "UPDATE collection_observations SET tags = :tags "
            "WHERE run_id = :run_id AND position = :position"
        ), {"tags": json.dumps(tags, ensure_ascii=False), "run_id": group["run_id"],
            "position": group["keep_position"]})
        for row in rows:
            if row["position"] != group["keep_position"]:
                connection.execute(text(
                    "DELETE FROM collection_observations WHERE run_id = :run_id AND position = :position"
                ), {"run_id": group["run_id"], "position": row["position"]})

    column_exists = connection.scalar(text(
        "SELECT COUNT(*) FROM information_schema.columns "
        "WHERE table_schema = DATABASE() AND table_name = 'collection_observations' "
        "AND column_name = '_kept_news_item_id'"
    ))
    if not column_exists:
        connection.exec_driver_sql(
            "ALTER TABLE collection_observations "
            "ADD COLUMN _kept_news_item_id CHAR(32) GENERATED ALWAYS AS "
            "(CASE WHEN filter_status = 'kept' THEN news_item_id ELSE NULL END) STORED"
        )
    index_exists = connection.scalar(text(
        "SELECT COUNT(*) FROM information_schema.statistics "
        "WHERE table_schema = DATABASE() AND table_name = 'collection_observations' "
        "AND index_name = 'uq_kept_observation_run_news'"
    ))
    if not index_exists:
        connection.exec_driver_sql(
            "CREATE UNIQUE INDEX uq_kept_observation_run_news "
            "ON collection_observations (run_id, _kept_news_item_id)"
        )
def downgrade():
    connection = op.get_bind()
    connection.exec_driver_sql("DROP TABLE collection_source_observations")
    connection.exec_driver_sql("DROP TABLE collection_category_relations")
    connection.exec_driver_sql(
        "ALTER TABLE collection_observations DROP INDEX uq_kept_observation_run_news, "
        "DROP COLUMN _kept_news_item_id"
    )
