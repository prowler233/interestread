"""按冻结配置比较已完成的报告，所有数字来自业务记录。"""

from collections import Counter, defaultdict
from hashlib import sha256
from html import escape
from datetime import timezone, timedelta
import json
from sqlalchemy import select
from src.db.tables import processing_runs


def version(snapshot):
    if not snapshot.get("semantic"):
        if "analysis" in snapshot:
            a = snapshot["analysis"]
            scope = ["agent-direct-v1", a.get("question"), a.get("investigation_scope"), a.get("collection")]
        else:
            scope = ["workflow-keyword-v1", snapshot.get("filter"), snapshot.get("crawl")]
        return sha256(json.dumps(scope, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
    semantic = snapshot.get("semantic") or {}
    suffix = f"{semantic.get('model_version', 'hybrid-v1')}:{semantic.get('dense_weight', 0.6)}:" \
             f"{semantic.get('sparse_weight', 0.4)}:{semantic.get('default_threshold', 0.48)}"
    if "analysis" in snapshot:
        a = snapshot["analysis"]
        scope = [
            "agent-hybrid-" + suffix,
            snapshot.get("tracking", {}).get("question", a.get("question")),
            a.get("collection"),
            a.get("semantic_v1"),
            a.get("news_search_protocol"),
        ]
    else:
        scope = ["workflow-hybrid-" + suffix, snapshot.get("filter"), snapshot.get("crawl")]
    return sha256(json.dumps(scope, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def topic_id(name):
    from uuid import NAMESPACE_URL, uuid5
    import unicodedata

    return str(
        uuid5(NAMESPACE_URL, "interestread:topic:" + unicodedata.normalize("NFKC", name).casefold().strip())
    )


def agent_topics(analysis):
    topics = defaultdict(set)
    headings = analysis.get("headings", [])
    for i, f in enumerate(analysis["findings"]):
        name = headings[i]["topic"] if i < len(headings) else "调查发现"
        topics[name].update(str(c["news_item_id"]) for c in f["citations"])
    return topics


async def history(sessions, run):
    r = processing_runs.c
    cfg = run["config_snapshot"]
    v = cfg.get("report_version")
    if not v:
        return []
    query = (
        select(r.finished_at, r.summary["report_ids"])
        .where(
            r.owner_id == run["owner_id"],
            r.config_snapshot["report_version"].astext == v,
            r.status.in_(("success", "partial")),
            r.finished_at < run["finished_at"],
        )
        .order_by(r.finished_at)
    )
    async with sessions() as session:
        return [(date, set(ids or [])) for date, ids in await session.execute(query)]


def overview(run, items, topics, previous, citations=None):
    ids = set(items)
    sources = Counter(items.values())
    seen = set().union(*(values for _, values in previous))
    cards = [("收录资讯数", len(ids)), ("新增资讯数", len(ids - seen))]
    if citations is not None:
        cards.extend([("调查轮次", run["summary"].get("turns", 0)), ("证据引用", citations)])

    def bars(title, rows):
        rows = list(rows)
        maximum = max([1] + [n for _, n in rows])
        html = "".join(
            f'<div class="statrow"><span>{escape(label)}</span><progress max="{maximum}" value="{n}"></progress><b>{n}</b></div>'
            for label, n in rows
        )
        return f"<div><h3>{title}</h3>{html or '暂无记录'}</div>"

    points = [*previous[-6:], (run.get("finished_at"), ids)]
    trend = [
        (
            date.astimezone(timezone(timedelta(hours=8))).strftime("%m-%d %H:%M") if date else "本期",
            len(values),
        )
        for date, values in points
    ]
    version_id = run["config_snapshot"].get("report_version", "")[:12]
    return (
        '<dl class="metrics">'
        + "".join(f"<div><dt>{k}</dt><dd>{v}</dd></div>" for k, v in cards)
        + '</dl><div class="statgrid">'
        + bars("主题分布", ((label, len(values)) for label, values in topics))
        + bars("来源分布", sources.most_common())
        + "</div>"
        + bars("历史变化趋势 · 收录篇数（UTC+8）", trend)
        + f'<p class="visual-meta">配置版本 {escape(version_id)} · 新增按同版本历史首次收录计算。每个主题独立去重。</p>'
    )
