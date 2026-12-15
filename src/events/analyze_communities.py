"""根据保存的证据版本重新计算分析结果，避免重复累加统计。"""
from collections import defaultdict
from datetime import datetime
from src.events.detect_diffusion import detect_diffusion


def analyze_communities(rows, source_status):
    entries = []
    for row in rows:
        if not row["decision"]["related"]:
            continue
        ev = row["evidence"]
        # 证据来源以分析时保存的版本为准，不根据最新正文重新拼接历史证据。
        for source, stamp in ev["sources"].items():
            ref = {"news_item_id": str(row["news_item_id"]), "url": ev["url"],
                   "fingerprint": row["fingerprint"], "source_id": source}
            entries.append({**row, "source_id": source, "ref": ref,
                            "time": stamp, "time_basis": "observed_at" if stamp else "analysis_at"})
    facts = {}
    buckets = defaultdict(lambda: {"news": {}, "themes": {}})
    first_themes = defaultdict(dict)
    for e in entries:
        stamp = e["time"] or str(e["analyzed_at"])
        bucket = stamp[:10]
        target = buckets[(e["source_id"], bucket)]
        target["news"][e["ref"]["news_item_id"]] = e["ref"]
        for claim in e["decision"]["themes"]:
            target["themes"].setdefault(claim["key"], []).append({**claim, "evidence": e["ref"],
                "time_basis": e["time_basis"]})
            if e["time"]:
                first_themes[claim["key"]].setdefault(e["source_id"], []).append((e["time"], e["ref"]))
        for claim in e["decision"]["facts"]:
            fact = facts.setdefault(claim["key"], {"key": claim["key"], "summary": claim["summary"],
                "time": stamp, "time_basis": e["time_basis"], "evidence": [], "communities": {}})
            fact["time"] = min(fact["time"], stamp)
            fact["evidence"].append({**e["ref"], "quote": claim["quote"]})
            fact["communities"].setdefault(e["source_id"], []).append(e["ref"])
    communities = []
    previous = {}
    for (source, bucket), value in sorted(buckets.items()):
        keys = set(value["themes"])
        old = previous.get(source, set())
        communities.append({"source_id": source, "time_bucket": bucket, "news_count": len(value["news"]),
            "news": list(value["news"].values()), "themes": value["themes"],
            "new_themes": sorted(keys - old), "continuing_themes": sorted(keys & old),
            "not_observed_again": sorted(old - keys)})
        previous[source] = old | keys
    continuities = []
    for theme, sources in first_themes.items():
        if len(sources) < 2:
            continue
        appearances = sorted([{"source_id": s, "first_observed_at": min(xs, key=lambda x: x[0])[0],
                               "evidence": sorted(xs, key=lambda x: x[0])[0][1]} for s, xs in sources.items()],
                             key=lambda x: (x["first_observed_at"], x["source_id"]))
        continuities.append({"level": 2, "theme": theme, "appearances": appearances,
                             "meaning": "采集范围内主题延续，时间先后不表示因果"})
    observed = sorted({e["source_id"] for e in entries})
    coverage = [{"source_id": s, **status,
                 "event_evidence_observed": s in observed} for s, status in sorted(source_status.items())]
    return {"timeline": sorted(facts.values(), key=lambda f: (f["time"], f["key"])),
            "communities": communities, "coverage": coverage,
            "cross_community_appearance": {"level": 1, "sources": observed},
            "theme_continuities": continuities, "diffusion_evidence": detect_diffusion(entries),
            "news": [{"evidence": e["ref"], "title": e["evidence"].get("title", ""), "relation": e["decision"]["relation"],
                      "time": e["time"], "analysis_at": str(e["analyzed_at"])} for e in entries],
            "limitations": ["时间为本站采集到该版本的时间，不是全网首发时间",
                "未覆盖或未采集到不表示无人讨论；旧正文无法从历史哈希恢复",
                "事实是来源声称的进展，未独立核实；主题变化不等于个人观点变化"]}

