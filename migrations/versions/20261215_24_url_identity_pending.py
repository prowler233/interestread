"""资讯按用户与规范化 URL 唯一；增加采集中 pending 状态并合并历史重复记录。

迁移前检查所有 news_items.id 引用（观察、事件种子、event_news），合并同用户同
规范化 URL 的旧记录时同步迁移关联和 JSON 引用；无法恢复已经合并的重复行，
因此降级只恢复结构与旧身份算法，不会重新拆分已合并记录。
"""
import json
from urllib.parse import unquote_plus, urlsplit, urlunsplit
from uuid import NAMESPACE_URL, UUID, uuid5

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

revision = "20261215_24"
down_revision = "20261215_23"
branch_labels = depends_on = None

TRACKING_PARAMS = frozenset({
    "fbclid", "gclid", "dclid", "gbraid", "wbraid", "msclkid", "yclid",
    "mc_cid", "mc_eid", "igshid", "mkt_tok", "spm", "scm", "scid",
    "share_token", "_hsenc", "_hsmi", "vero_id", "oly_enc_id", "oly_anon_id",
})
NEWS_COLUMNS = [
    "id", "owner_id", "normalized_url", "title", "url", "channel", "source_id", "source_item_id",
    "source_excerpt", "content", "author", "published_at", "rank", "source_position",
    "source_updated_at", "version_summary", "filter_status", "filter_reason", "tags",
    "ai_summary", "last_run_id", "first_seen_at", "last_seen_at", "purged_at",
]
PRESERVE = ("content", "source_excerpt", "author", "published_at", "source_updated_at", "version_summary")
JSON_REFERENCES = (
    ("processing_runs", "summary"),
    ("analysis_sessions", "evidence"),
    ("analysis_sessions", "final_result"),
    ("events", "identity"),
    ("event_news", "evidence"),
    ("event_news", "decision"),
)


def normalize_url(value) -> str:
    raw = str(value).strip()
    try:
        parts = urlsplit(raw)
    except ValueError:
        return raw.split("#", 1)[0]
    scheme = parts.scheme.lower()
    if not scheme or not parts.netloc:
        return raw.split("#", 1)[0]
    host = (parts.hostname or "").rstrip(".").lower()
    if not host:
        return raw.split("#", 1)[0]
    host = f"[{host}]" if ":" in host else host
    try:
        port = parts.port
    except ValueError:
        port = None
    if port is not None and not ((scheme == "http" and port == 80) or (scheme == "https" and port == 443)):
        host = f"{host}:{port}"
    if parts.username is not None:
        host = parts.username + (f":{parts.password}" if parts.password is not None else "") + "@" + host
    path = parts.path or "/"
    kept = []
    for segment in parts.query.split("&"):
        if not segment:
            continue
        name = unquote_plus(segment.split("=", 1)[0]).casefold()
        if name.startswith("utm_") or name in TRACKING_PARAMS:
            continue
        kept.append(segment)
    return urlunsplit((scheme, host, path, "&".join(kept), ""))


def legacy_identity(owner_id, url, title):
    key = json.dumps([url, title], separators=(",", ":"))
    namespace = NAMESPACE_URL if owner_id is None else UUID(str(owner_id))
    return uuid5(namespace, key)


def new_identity(owner_id, normalized_url):
    namespace = NAMESPACE_URL if owner_id is None else UUID(str(owner_id))
    return uuid5(namespace, normalized_url)


def _insert_news(conn, row):
    values = {}
    for name in NEWS_COLUMNS:
        if name == "normalized_url" and name not in row:
            value = normalize_url(row.get("url") or "")
        elif name not in row:
            continue
        else:
            value = row.get(name)
        if name in ("tags",):
            values[name] = json.dumps(value if value is not None else [])
        else:
            values[name] = value
    columns = list(values)
    params = {name: values[name] for name in columns}
    sql = f"INSERT INTO news_items ({', '.join(columns)}) VALUES ({', '.join(':' + n for n in columns)})"
    conn.execute(sa.text(sql), params)


def _repoint(conn, old_id, new_id):
    if str(old_id) == str(new_id):
        return
    conn.execute(sa.text("UPDATE collection_observations SET news_item_id=:new WHERE news_item_id=:old"),
                 {"old": old_id, "new": new_id})
    conn.execute(sa.text("""
        INSERT INTO event_news (event_id, news_item_id, fingerprint, run_id, analyzed_at, evidence, decision)
        SELECT event_id, :new, fingerprint, run_id, analyzed_at, evidence, decision
        FROM event_news WHERE news_item_id=:old
        ON CONFLICT (event_id, news_item_id, fingerprint) DO UPDATE SET
          run_id=EXCLUDED.run_id, analyzed_at=EXCLUDED.analyzed_at,
          evidence=EXCLUDED.evidence, decision=EXCLUDED.decision
    """), {"old": old_id, "new": new_id})
    conn.execute(sa.text("DELETE FROM event_news WHERE news_item_id=:old"), {"old": old_id})
    event_ids = [row[0] for row in conn.execute(
        sa.text("SELECT id FROM events WHERE seed_news_id=:old"), {"old": old_id})]
    for event_id in event_ids:
        conflict = conn.execute(sa.text(
            "SELECT 1 FROM events WHERE seed_news_id=:new AND id<>:event_id"),
            {"new": new_id, "event_id": event_id}).first()
        conn.execute(sa.text("UPDATE events SET seed_news_id=:seed WHERE id=:event_id"),
                     {"seed": None if conflict else new_id, "event_id": event_id})


def _replace_json_refs(mapping):
    if not mapping:
        return
    text_map = {str(old): str(new) for old, new in mapping.items()}

    def convert(value):
        if isinstance(value, str):
            return text_map.get(value, value)
        if isinstance(value, list):
            return [convert(v) for v in value]
        if isinstance(value, dict):
            return {text_map.get(str(k), k): convert(v) for k, v in value.items()}
        return value

    conn = op.get_bind()
    for table, column in JSON_REFERENCES:
        if table == "event_news":
            rows = conn.execute(sa.text(
                f"SELECT event_id, news_item_id, fingerprint, {column} FROM event_news "
                f"WHERE {column} IS NOT NULL")).mappings().all()
            for row in rows:
                changed = convert(json.loads(json.dumps(row[column], default=str)))
                if changed != row[column]:
                    conn.execute(sa.text(
                        f"UPDATE event_news SET {column}=CAST(:value AS jsonb) "
                        "WHERE event_id=:event_id AND news_item_id=:news_item_id AND fingerprint=:fingerprint"),
                        {"value": json.dumps(changed, ensure_ascii=False, default=str),
                         "event_id": row["event_id"], "news_item_id": row["news_item_id"],
                         "fingerprint": row["fingerprint"]})
        else:
            rows = conn.execute(sa.text(
                f"SELECT id, {column} FROM {table} WHERE {column} IS NOT NULL")).mappings().all()
            for row in rows:
                changed = convert(json.loads(json.dumps(row[column], default=str)))
                if changed != row[column]:
                    conn.execute(sa.text(f"UPDATE {table} SET {column}=CAST(:value AS jsonb) WHERE id=:id"),
                                 {"value": json.dumps(changed, ensure_ascii=False, default=str), "id": row["id"]})


def upgrade():
    conn = op.get_bind()
    op.add_column("news_items", sa.Column("normalized_url", sa.Text(), nullable=True))
    rows = [dict(row) for row in conn.execute(sa.text(
        "SELECT id, owner_id, title, url, content, channel, source_id, source_item_id, "
        "source_excerpt, author, published_at, rank, source_position, source_updated_at, "
        "version_summary, filter_status, filter_reason, tags, ai_summary, last_run_id, "
        "first_seen_at, last_seen_at, purged_at FROM news_items")).mappings().all()]
    groups = {}
    for row in rows:
        normalized = normalize_url(row["url"])
        row["normalized_url"] = normalized
        groups.setdefault((row["owner_id"], normalized), []).append(row)

    mapping = {}
    normalized_by_id = {}
    for (owner_id, normalized), group in groups.items():
        target = new_identity(owner_id, normalized)
        normalized_by_id[str(target)] = normalized
        if len(group) == 1 and str(group[0]["id"]) == str(target):
            continue
        ordered = sorted(group, key=lambda r: (
            r["last_seen_at"], len(r.get("content") or ""), str(r["id"])))
        latest = ordered[-1]
        merged = dict(latest)
        for field in PRESERVE:
            merged[field] = next((r[field] for r in reversed(ordered)
                                  if r.get(field) not in (None, "")), latest.get(field))
        merged["id"] = target
        merged["owner_id"] = owner_id
        merged["normalized_url"] = normalized
        merged["first_seen_at"] = min(r["first_seen_at"] for r in group)
        merged["last_seen_at"] = max(r["last_seen_at"] for r in group)
        if any(r.get("purged_at") for r in group):
            merged["purged_at"] = max(r["purged_at"] for r in group if r.get("purged_at"))
        target_exists = any(str(r["id"]) == str(target) for r in group)
        if target_exists:
            assignments = ", ".join(f"{name}=:{name}" for name in NEWS_COLUMNS if name != "id")
            params = {name: (json.dumps(merged.get(name)) if name == "tags" else merged.get(name))
                      for name in NEWS_COLUMNS if name != "id"}
            params["id"] = target
            conn.execute(sa.text(f"UPDATE news_items SET {assignments} WHERE id=:id"), params)
        else:
            _insert_news(conn, merged)
        for row in group:
            old_id = row["id"]
            if str(old_id) != str(target):
                mapping[str(old_id)] = str(target)
                _repoint(conn, old_id, target)
                conn.execute(sa.text("DELETE FROM news_items WHERE id=:id"), {"id": old_id})
    for row in rows:
        old = str(row["id"])
        target = mapping.get(old, old)
        normalized_by_id[target] = row["normalized_url"]
    for item_id, normalized in normalized_by_id.items():
        conn.execute(sa.text("UPDATE news_items SET normalized_url=:url WHERE id=:id"),
                     {"url": normalized, "id": UUID(item_id)})
    _replace_json_refs(mapping)

    op.alter_column("news_items", "normalized_url", nullable=False,
                    comment="统一规范化后的 URL：去 fragment 和追踪参数，保留路径大小写与业务参数；与归属共同确定身份。")
    op.alter_column("news_items", "id", comment="用户范围内按规范化 URL 生成 UUID5；系统范围使用系统命名空间。")
    op.alter_column("news_items", "url", comment="来源提供的原始资讯链接，保留追踪参数和原始大小写。")
    op.alter_column("news_items", "filter_status",
                    comment="最近一次观察的筛选结果：kept 保留、excluded 排除、insufficient 信息不足、failed 筛选失败、pending 采集中待处理。")
    op.alter_column("collection_observations", "filter_status",
                    comment="本次筛选结果，和主表的当前结果可以不同；pending 表示已入库待处理，不是正式结果。")
    op.drop_constraint("ck_news_filter_status", "news_items", type_="check")
    op.create_check_constraint("ck_news_filter_status", "news_items",
                               "filter_status IN ('kept','excluded','insufficient','failed','pending')")
    op.drop_constraint("ck_observation_filter_status", "collection_observations", type_="check")
    op.create_check_constraint("ck_observation_filter_status", "collection_observations",
                               "filter_status IN ('kept','excluded','insufficient','failed','pending')")
    op.create_index("uq_news_items_owner_normalized_url", "news_items", ["owner_id", "normalized_url"],
                    unique=True, postgresql_where=sa.text("owner_id IS NOT NULL"))
    op.create_index("uq_news_items_system_normalized_url", "news_items", ["normalized_url"],
                    unique=True, postgresql_where=sa.text("owner_id IS NULL"))


def downgrade():
    conn = op.get_bind()
    op.drop_index("uq_news_items_system_normalized_url", table_name="news_items")
    op.drop_index("uq_news_items_owner_normalized_url", table_name="news_items")
    op.drop_constraint("ck_observation_filter_status", "collection_observations", type_="check")
    op.create_check_constraint("ck_observation_filter_status", "collection_observations",
                               "filter_status IN ('kept','excluded','insufficient','failed')")
    op.drop_constraint("ck_news_filter_status", "news_items", type_="check")
    op.create_check_constraint("ck_news_filter_status", "news_items",
                               "filter_status IN ('kept','excluded','insufficient','failed')")
    conn.execute(sa.text("UPDATE news_items SET filter_status='failed', filter_reason='降级前处于采集中' "
                         "WHERE filter_status='pending'"))
    conn.execute(sa.text("UPDATE collection_observations SET filter_status='failed', filter_reason='降级前处于采集中' "
                         "WHERE filter_status='pending'"))
    rows = [dict(row) for row in conn.execute(sa.text(
        "SELECT id, owner_id, title, url, content, channel, source_id, source_item_id, "
        "source_excerpt, author, published_at, rank, source_position, source_updated_at, "
        "version_summary, filter_status, filter_reason, tags, ai_summary, last_run_id, "
        "first_seen_at, last_seen_at, purged_at FROM news_items")).mappings().all()]
    mapping = {}
    for row in rows:
        legacy = legacy_identity(row["owner_id"], row["url"], row["title"])
        old_id = row["id"]
        mapping[str(old_id)] = str(legacy)
        if str(old_id) == str(legacy):
            continue
        restored = dict(row)
        restored["id"] = legacy
        _insert_news(conn, restored)
        _repoint(conn, old_id, legacy)
        conn.execute(sa.text("DELETE FROM news_items WHERE id=:id"), {"id": old_id})
    _replace_json_refs(mapping)
    op.alter_column("news_items", "id", comment="资讯身份：按 URL 与标题生成 UUID5，不含来源；正文变化不改变身份。")
    op.alter_column("news_items", "url", comment="资讯链接；与标题共同确定身份。")
    op.alter_column("news_items", "filter_status",
                    comment="最近一次观察的筛选结果：kept 保留、excluded 排除、insufficient 信息不足、failed 筛选失败。")
    op.alter_column("collection_observations", "filter_status", comment="本次筛选结果，和主表的当前结果可以不同。")
    op.drop_column("news_items", "normalized_url")
