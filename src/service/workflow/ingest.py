"""Workflow 正式入库前的数据库辅助：近期 BM25 语料、URL 精确去重与 SimHash 近似去重。"""
from collections import defaultdict
from dataclasses import dataclass
from datetime import timedelta

from sqlalchemy import select

from src.db.database import now
from src.db.tables import news_items
from src.news.relevance import BM25Corpus, build_corpus


@dataclass(frozen=True)
class RecentFingerprint:
    normalized_url: str
    source_id: str
    simhash: int


class NewsIngestService:
    """单个 Workflow 的近期状态缓存。

    - BM25 语料来自近期已保留资讯的标题与摘要，只做有界 LIMIT 查询；
    - SimHash 只比较近期指纹，不扫描全表；
    - 同一来源的高相似内容才判为近似重复，保留不同来源的报道。
    """

    def __init__(self, *, sessions, owner_id, settings, corpus: BM25Corpus | None,
                 fingerprints: list[RecentFingerprint]):
        self.sessions = sessions
        self.owner_id = owner_id
        self.corpus = corpus
        self.threshold = settings.simhash_max_distance
        self.fingerprints = defaultdict(list)
        for recent in fingerprints:
            self.remember(recent.source_id, recent.normalized_url, recent.simhash)

    @classmethod
    async def load(cls, sessions, owner_id, settings) -> "NewsIngestService":
        cutoff = now() - timedelta(days=settings.simhash_window_days)
        limit = settings.simhash_recent_limit
        statement = select(
            news_items.c.normalized_url, news_items.c.source_id, news_items.c.simhash,
            news_items.c.title, news_items.c.source_excerpt,
        ).where(news_items.c.filter_status == "kept", news_items.c.last_seen_at >= cutoff)
        if owner_id is None:
            statement = statement.where(news_items.c.owner_id.is_(None))
        else:
            statement = statement.where(news_items.c.owner_id == owner_id)
        statement = statement.order_by(news_items.c.last_seen_at.desc()).limit(limit)
        async with sessions() as session:
            rows = (await session.execute(statement)).mappings().all()
        corpus = build_corpus(
            ((row["title"], row["source_excerpt"]) for row in rows),
            title_weight=settings.title_weight) if settings.keyword.groups() else None
        fingerprints = [
            RecentFingerprint(row["normalized_url"], row["source_id"], int(row["simhash"], 16))
            for row in rows if row["simhash"]
        ]
        return cls(sessions=sessions, owner_id=owner_id, settings=settings,
                   corpus=corpus, fingerprints=fingerprints)

    async def existing_urls(self, urls) -> set[str]:
        """通过 news_items 的 (owner_id, normalized_url) 唯一索引判断 URL 是否已存在。"""
        urls = set(urls)
        if not urls:
            return set()
        statement = select(news_items.c.normalized_url).where(news_items.c.normalized_url.in_(urls))
        if self.owner_id is None:
            statement = statement.where(news_items.c.owner_id.is_(None))
        else:
            statement = statement.where(news_items.c.owner_id == self.owner_id)
        async with self.sessions() as session:
            return set((await session.scalars(statement)).all())

    def _fingerprint_keys(self, source, fingerprint):
        if self.threshold > 3:
            yield (source,)
        else:
            # 64 位分成四段。最多三位不同的指纹至少有一段完全相同。
            for offset in range(0, 64, 16):
                yield (source, offset, (fingerprint >> offset) & 0xffff)

    def near_duplicate(self, source, url, fingerprint) -> bool:
        return any(
            recent_url != url and (fingerprint ^ recent).bit_count() <= self.threshold
            for key in self._fingerprint_keys(source, fingerprint)
            for recent_url, recent in self.fingerprints.get(key, ())
        )

    def remember(self, source, url, fingerprint) -> None:
        for key in self._fingerprint_keys(source, fingerprint):
            self.fingerprints[key].append((url, fingerprint))
