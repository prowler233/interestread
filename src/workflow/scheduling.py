"""Workflow 管道在途水位与按小标题/关键词轮询的采集状态。"""
from __future__ import annotations

from dataclasses import dataclass
from math import ceil
from typing import Any

from config.filter_settings import FilterSettings

INFLIGHT_STAGES = (
    "waiting_parse", "parsing", "waiting_store", "storing",
)


class InflightTracker:
    """管道在途资讯总量（In-flight）：跨解析、关键词筛选、入库所有阶段。

    到高水位暂停新的采集，降到低水位恢复。目标数量为空时不启用背压。
    """

    def __init__(self, target: int | None):
        self.target = target
        self.high = target * 3 if target else None
        self.low = (target * 3) // 2 if target else None  # floor(target * 1.5)
        self.paused = False
        self._stages: dict[Any, str] = {}
        self._counts: dict[str, int] = {stage: 0 for stage in INFLIGHT_STAGES}
        import asyncio
        self._resume = asyncio.Event()
        self._resume.set()

    @property
    def total(self) -> int:
        return len(self._stages)

    def _refresh_pause(self) -> None:
        if self.high is None or self.low is None:
            return
        if not self.paused and self.total >= self.high:
            self.paused = True
            self._resume.clear()
        elif self.paused and self.total <= self.low:
            self.paused = False
            self._resume.set()

    def set_stage(self, token, stage: str) -> None:
        if stage not in self._counts:
            raise ValueError(f"未知在途阶段: {stage}")
        old = self._stages.get(token)
        if old == stage:
            return
        if old is not None:
            self._counts[old] -= 1
        self._stages[token] = stage
        self._counts[stage] += 1
        self._refresh_pause()

    def finish(self, token) -> None:
        old = self._stages.pop(token, None)
        if old is not None:
            self._counts[old] -= 1
        self._refresh_pause()

    async def wait_allowed(self) -> None:
        """采集侧调用：高水位暂停等待，直到在途总量降到低水位。"""
        while self.paused:
            await self._resume.wait()

    def snapshot(self) -> dict:
        return {
            "inflight": self.total,
            "inflight_stages": {stage: self._counts[stage] for stage in INFLIGHT_STAGES},
            "inflight_high": self.high,
            "inflight_low": self.low,
            "inflight_paused": self.paused,
        }


@dataclass(frozen=True)
class PollSection:
    key: str
    label: str
    title: str
    keywords: tuple[str, ...]


def section_specs(settings: FilterSettings) -> list[PollSection]:
    """主题下的小标题列表；关键词是每个小标题的轮询词。"""
    sections = []
    for topic in settings.keyword.topics:
        for section in topic.sections:
            keywords = tuple(dict.fromkeys(word.strip() for word in section.keywords if word.strip()))
            if keywords:
                sections.append(PollSection(
                    key=str(section.id), label=f"{topic.title} / {section.title}",
                    title=section.title, keywords=keywords,
                ))
    return sections


def distribute_quotas(total: int, sections: list[PollSection]) -> dict[str, int]:
    """小标题有效资讯配额：均分目标，余数按配置顺序均衡分配（每个差不超过 1）。"""
    if not sections:
        return {}
    base, remainder = divmod(max(0, int(total)), len(sections))
    return {section.label: base + (1 if index < remainder else 0)
            for index, section in enumerate(sections)}


def keyword_paging(quota: int, keyword_count: int, *, per_keyword_limit: int | None = None,
                   page_size: int | None = None) -> tuple[int, int, int]:
    """由最终目标计算最终有效入库上限 m；每页 p 是采集页大小，不按 m 限流。

    m = ceil(Q / K)，只用于 coordinator.keep 的真实有效入库计数（过滤/去重后才计入）。
    每页 p 默认 5 条；n = ceil(m / p) 只是理想情况下的预计页数，用于展示，
    不能作为停止翻页的依据——翻页一直持续到真正有效入库达到 m 或来源耗尽。
    """
    q = max(0, int(quota))
    k = max(1, int(keyword_count))
    m = max(1, int(per_keyword_limit)) if per_keyword_limit is not None else max(1, ceil(q / k))
    p = max(1, int(page_size)) if page_size is not None else 5
    return m, max(1, ceil(m / p)), p


def polling_limits(quota: int, keyword_count: int, *, per_keyword_limit: int | None = None,
                   page_size: int | None = None) -> tuple[int, int]:
    m, n, _ = keyword_paging(quota, keyword_count, per_keyword_limit=per_keyword_limit,
                             page_size=page_size)
    return m, n


class PollingController:
    """按小标题轮询、每个小标题每轮只选一个关键词；状态可跨设备交接持久化。"""

    def __init__(self, settings: FilterSettings, target: int | None, state: dict | None = None, *,
                 per_keyword_limit: int | None = None, page_size: int | None = None,
                 run_id: str | None = None):
        self.enabled = bool(settings.keyword.topics) and target is not None and target > 0
        self.target = target
        self.run_id = run_id
        self.per_keyword_limit_override = per_keyword_limit
        self.page_size_override = page_size
        self.sections = section_specs(settings) if self.enabled else []
        self.section_by_key = {section.key: section for section in self.sections}
        self.quotas = distribute_quotas(target or 0, self.sections)
        self.tag_limits = dict(self.quotas)
        self.limits: dict[str, dict[str, int]] = {}
        for section in self.sections:
            quota = self.quotas[section.label]
            m, n, page = keyword_paging(quota, len(section.keywords),
                                        per_keyword_limit=per_keyword_limit, page_size=page_size)
            self.limits[section.key] = {"m": m, "n": n, "page_size": page, "quota": quota}
        self.state = state or {"sources": {}}
        self.state.setdefault("sources", {})

    def export_state(self) -> dict:
        return {"sources": self.state["sources"]}

    def _source(self, source_id: str) -> dict:
        return self.state["sources"].setdefault(source_id, {
            "cursor": {}, "rounds": {}, "exhausted": [], "seen": [], "stats": {
                "raw_count_known": 0, "raw_unknown_count": 0, "examined_count": 0,
                "valid_count": 0, "skipped_count": 0, "skip_reasons": {},
                "duplicate_count": 0, "limited_count": 0, "max_items_limited_count": 0,
                "dropped": 0, "failures": [],
            },
        })

    @staticmethod
    def _round_key(section_key: str, keyword: str) -> str:
        return f"{section_key}\x1f{keyword}"

    def section_full(self, section: PollSection, coordinator) -> bool:
        return bool(self.tag_limits.get(section.label, 0) <=
                    coordinator.tag_kept.get(section.label, 0))

    def keyword_available(self, source_id: str, section: PollSection, keyword: str,
                          coordinator) -> bool:
        state = self._source(source_id)
        if state.get("disabled"):
            return False
        limit = self.limits[section.key]
        key = self._round_key(section.key, keyword)
        if key in state.get("exhausted", []):
            return False
        # m 只统计真正去重、语义通过并成功入库的有效资讯；未达标则继续翻页。
        return coordinator.keyword_kept.get(coordinator.keyword_key(source_id, keyword), 0) < limit["m"]

    def plan_source(self, source_id: str, coordinator) -> list[dict]:
        """一次轮询：每个未满小标题只选当前一个可用关键词。"""
        state = self._source(source_id)
        jobs = []
        for section in self.sections:
            if self.section_full(section, coordinator):
                continue
            keywords = section.keywords
            cursor = int(state["cursor"].get(section.key, 0)) % len(keywords)
            for offset in range(len(keywords)):
                index = (cursor + offset) % len(keywords)
                keyword = keywords[index]
                if not self.keyword_available(source_id, section, keyword, coordinator):
                    continue
                rounds = int(state["rounds"].get(self._round_key(section.key, keyword), 0))
                jobs.append({"section": section, "keyword_index": index,
                             "keyword": keyword, "round": rounds, "page": rounds})
                break
        return jobs

    def page_cursor(self, section_key: str, rounds_used: int, *,
                    fallback_limit: int = 100) -> dict:
        """分页游标；不支持分页时首轮一次取平台可返回的全部（上限 100 条）再缓存。"""
        limit = self.limits[section_key]
        return {"page": int(rounds_used), "page_size": limit["page_size"],
                "limit": max(1, min(int(fallback_limit), 100))}

    def commit_query(self, source_id: str, job: dict) -> None:
        state = self._source(source_id)
        section = job["section"]
        keyword = job["keyword"]
        state["cursor"][section.key] = (job["keyword_index"] + 1) % len(section.keywords)
        key = self._round_key(section.key, keyword)
        state["rounds"][key] = int(state["rounds"].get(key, 0)) + 1

    def exhaust_keyword(self, source_id: str, section: PollSection, keyword: str) -> None:
        """来源分页耗尽或缓存消费完；独立于有效配额，不能把 rounds 写成 n 来假装耗尽。"""
        state = self._source(source_id)
        exhausted = state.setdefault("exhausted", [])
        key = self._round_key(section.key, keyword)
        if key not in exhausted:
            exhausted.append(key)

    def seen_urls(self, source_id: str) -> set[str]:
        return set(self._source(source_id)["seen"])

    def remember_urls(self, source_id: str, urls) -> None:
        state = self._source(source_id)
        current = set(state["seen"])
        for url in urls:
            if url not in current:
                state["seen"].append(url)
                current.add(url)

    def add_result(self, source_id: str, summary, accepted: int, dropped: int) -> None:
        stats = self._source(source_id)["stats"]
        stats["raw_count_known"] += int(summary.raw_count_known or 0)
        stats["raw_unknown_count"] += int(summary.raw_unknown_count or 0)
        stats["examined_count"] += int(summary.examined_count or 0)
        stats["valid_count"] += int(accepted)
        stats["skipped_count"] += int(summary.skipped_count or 0)
        reasons = stats["skip_reasons"]
        for key, value in (summary.skip_reasons or {}).items():
            reasons[key] = reasons.get(key, 0) + int(value)
        stats["duplicate_count"] += int(summary.duplicate_count or 0)
        stats["limited_count"] += int(summary.limited_count or 0)
        stats["max_items_limited_count"] += int(summary.max_items_limited_count or 0)
        stats["dropped"] += int(dropped)

    def add_emitted(self, source_id: str, accepted: int, dropped: int) -> None:
        stats = self._source(source_id)["stats"]
        stats["valid_count"] += int(accepted)
        stats["dropped"] += int(dropped)

    def record_failure(self, source_id: str, failure) -> None:
        source = self._source(source_id)
        data = failure.model_dump(mode="json") if hasattr(failure, "model_dump") else dict(failure)
        from src.tasks.failures import business_record
        source["stats"]["failures"].append(business_record(data, data.get("trace_id", "")))
        if data.get("stop_source") or data.get("error_type") in ("OpenCliAuthError", "OpenCliCommandUnavailable", "OpenCliConnectionUnavailable"):
            source["disabled"] = True

    def stats(self, source_id: str) -> dict:
        return self._source(source_id)["stats"]

    def keyword_limit(self, item) -> int | None:
        """最终有效资讯计入的（来源, 关键词）m 上限。"""
        if not self.enabled or not getattr(item, "search_query", None):
            return None
        limits = [self.limits[key]["m"] for key in (item.search_tags or ())
                  if key in self.limits]
        return min(limits) if limits else None


POLLING_CACHE_TTL = 3600


def _cache_key(run_id: str, source_id: str, keyword: str) -> str:
    import hashlib
    from config.api_settings import QueueSettings
    digest = hashlib.sha256(f"{source_id}\x1f{keyword}".encode()).hexdigest()
    return f"{QueueSettings().queue_name}:polling:{run_id}:{digest}"


async def save_keyword_results(run_id: str | None, source_id: str, keyword: str, items) -> bool:
    """不支持分页的来源首轮一次性取回的 15 条临时缓存；不落 PostgreSQL。"""
    if not run_id:
        return False
    import json
    from redis.asyncio import Redis
    from config.api_settings import QueueSettings
    client = Redis.from_url(QueueSettings().redis_url.get_secret_value(), decode_responses=True,
                            socket_timeout=5, socket_connect_timeout=5)
    try:
        await client.set(_cache_key(run_id, source_id, keyword),
                         json.dumps([item.model_dump(mode="json") for item in items], ensure_ascii=False),
                         ex=POLLING_CACHE_TTL)
        return True
    finally:
        await client.aclose()


async def load_cached_keyword_results(run_id: str | None, source_id: str, keyword: str):
    """读取缓存的一页结果；缓存不存在返回 None。"""
    if not run_id:
        return None
    import json
    from redis.asyncio import Redis
    from config.api_settings import QueueSettings
    client = Redis.from_url(QueueSettings().redis_url.get_secret_value(), decode_responses=True,
                            socket_timeout=5, socket_connect_timeout=5)
    try:
        raw = await client.get(_cache_key(run_id, source_id, keyword))
        return json.loads(raw) if raw is not None else None
    finally:
        await client.aclose()


async def clear_cached_keyword_results(run_id: str | None, source_id: str, keyword: str) -> None:
    if not run_id:
        return
    from redis.asyncio import Redis
    from config.api_settings import QueueSettings
    client = Redis.from_url(QueueSettings().redis_url.get_secret_value(), decode_responses=True,
                            socket_timeout=5, socket_connect_timeout=5)
    try:
        await client.delete(_cache_key(run_id, source_id, keyword))
    finally:
        await client.aclose()
