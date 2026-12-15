"""根据固定事件锚点召回候选，不做兴趣筛选；按主键游标分页。"""
import hashlib
import json
from datetime import timedelta
from sqlalchemy import or_, select
from src.db.tables import news_items


def evidence_input(row):
    return {k: str(row[k]) if row[k] is not None else None for k in (
        "id", "title", "url", "source_excerpt", "content", "published_at", "source_updated_at")}


def fingerprint(evidence):
    return hashlib.sha256(json.dumps(evidence, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


async def find_candidates(session, identity, seed, after=None, limit=100):
    start = seed["published_at"] or seed["first_seen_at"]
    conditions = [news_items.c.owner_id == seed["owner_id"],
                  news_items.c.filter_status != "pending",
                  or_(news_items.c.published_at >= start - timedelta(days=7),
                      news_items.c.published_at.is_(None)),
                  or_(*[or_(news_items.c.title.icontains(a, autoescape=True),
                            news_items.c.content.icontains(a, autoescape=True),
                            news_items.c.source_excerpt.icontains(a, autoescape=True)) for a in identity.anchors])]
    if after is not None:
        conditions.append(news_items.c.id > after)
    return (await session.execute(select(news_items).where(*conditions).order_by(
        news_items.c.id).limit(limit))).mappings().all()
