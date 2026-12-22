"""精简资讯来源字段，完整正文迁入 Redis。"""
import html
import json
import re
from hashlib import sha256
from urllib.parse import urlsplit, urlunsplit

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB
from redis import Redis

from config.api_settings import QueueSettings

revision = "20261216_29"
down_revision = "20261216_28"
branch_labels = depends_on = None

TTL = 86400
NEWS_FIELDS = ("source_item_id", "author", "rank", "source_position", "source_updated_at", "version_summary")
OBSERVATION_FIELDS = ("source_item_id", "rank", "source_position")


def _canonical_url(value):
    """迁移专用：当时保存的事件证据链接归一化规则，不依赖后续版本的应用代码。"""
    try:
        parts = urlsplit(html.unescape(value).rstrip(".,;。，；"))
        if parts.scheme not in ("https", "http") or not parts.hostname or parts.username or parts.password:
            return None
        return urlunsplit((parts.scheme.lower(), parts.netloc.lower(), parts.path or "/", parts.query, ""))
    except ValueError:
        return None


def _links_in(evidence):
    text = "\n".join(evidence.get(k, "") for k in ("source_excerpt", "content"))
    return {url for raw in re.findall(r'https?://[^\s<>"\x27)\]，。；]+', text)
            if (url := _canonical_url(raw))} | set(evidence.get("links", []))


def _cache(client, key, value):
    # Redis 不可用即中止迁移，不能先删正文再尝试缓存。
    if not client.set(key, json.dumps(value, ensure_ascii=False, default=str), ex=TTL):
        raise RuntimeError("正文写入缓存失败，数据库未精简")


def _compact_columns(table, fields):
    op.add_column(table, sa.Column("source_details", JSONB(),
                                  nullable=False, server_default=sa.text("'{}'::jsonb")))
    pairs = ", ".join(f"'{field}', {field}" for field in fields)
    expression = f"jsonb_strip_nulls(jsonb_build_object({pairs}))"
    if "version_summary" in fields:
        expression += " - CASE WHEN version_summary = '' THEN 'version_summary' ELSE '' END"
    op.execute(sa.text(f"UPDATE {table} SET source_details = {expression}"))
    for field in fields:
        op.drop_column(table, field)


def upgrade():
    db = op.get_bind()
    settings = QueueSettings()
    prefix = settings.queue_name
    client = Redis.from_url(settings.redis_url.get_secret_value(), socket_timeout=5, socket_connect_timeout=5)
    try:
        for row in db.execute(sa.text("SELECT owner_id, normalized_url, title, content FROM news_items WHERE content <> ''")).mappings():
            key = f"{prefix}:user_content:{row['owner_id']}:{sha256(row['normalized_url'].encode()).hexdigest()}"
            page = {"title": row["title"], "url": row["normalized_url"], "content": row["content"]}
            _cache(client, key + ":" + sha256(row["content"].encode()).hexdigest(), page)
            client.set(key, json.dumps(page, ensure_ascii=False), ex=TTL, nx=True)
        for row in db.execute(sa.text("SELECT id, evidence FROM analysis_sessions")).mappings():
            evidence = row["evidence"]
            changed = False
            for saved in evidence.values():
                for field in ("snapshot", "library_snapshot"):
                    snapshot = saved.get(field)
                    if not snapshot or "content" not in snapshot:
                        continue
                    if snapshot["content"]:
                        batch_key = "body:" + sha256(json.dumps(snapshot, sort_keys=True).encode()).hexdigest()
                        if not client.hset(f"{prefix}:candidates:{row['id']}", batch_key,
                            json.dumps({"items": [snapshot], "output": {}}, ensure_ascii=False)):
                            # 已存在的不可变批次也可安全复用。
                            if not client.hexists(f"{prefix}:candidates:{row['id']}", batch_key):
                                raise RuntimeError("会话正文缓存失败")
                        client.expire(f"{prefix}:candidates:{row['id']}", TTL)
                        snapshot["cache_key"] = batch_key
                        snapshot["content_hash"] = sha256(" ".join(snapshot["content"].split()).encode()).hexdigest()
                    snapshot.pop("content", None)
                    changed = True
            if changed:
                db.execute(sa.text("UPDATE analysis_sessions SET evidence=CAST(:evidence AS jsonb) WHERE id=:id"),
                           {"id": row["id"], "evidence": json.dumps(evidence, ensure_ascii=False)})
        for row in db.execute(sa.text("SELECT id, run_id, result FROM device_jobs WHERE result IS NOT NULL")).mappings():
            if "cache_key" in row["result"]:
                continue
            key = f"{prefix}:candidates:{row['run_id']}:payload:{row['id']}"
            _cache(client, key, row["result"])
            db.execute(sa.text("UPDATE device_jobs SET result=CAST(:result AS jsonb) WHERE id=:id"),
                       {"id": row["id"], "result": json.dumps({"ok": row["result"].get("ok", False), "cache_key": key,
                            **({"error_type": row["result"]["error_type"]} if row["result"].get("error_type") else {})})})
        for row in db.execute(sa.text("SELECT event_id, news_item_id, fingerprint, evidence FROM event_news")).mappings():
            evidence = row["evidence"]
            if "content" not in evidence:
                continue
            key = f"{prefix}:event_evidence:{row['event_id']}:{row['news_item_id']}:{row['fingerprint']}"
            _cache(client, key, evidence)
            evidence["links"] = sorted(_links_in(evidence))
            evidence.pop("content")
            db.execute(sa.text("""UPDATE event_news SET evidence=CAST(:evidence AS jsonb)
                WHERE event_id=:event_id AND news_item_id=:news_item_id AND fingerprint=:fingerprint"""),
                {**row, "evidence": json.dumps(evidence, ensure_ascii=False)})
    finally:
        client.close()
    _compact_columns("news_items", NEWS_FIELDS)
    _compact_columns("collection_observations", OBSERVATION_FIELDS)
    op.drop_column("news_items", "content_length")
    op.drop_column("news_items", "content")


def downgrade():
    raise RuntimeError("正文已改为限时缓存；降级须使用迁移前备份，不能用空正文伪装恢复。")
