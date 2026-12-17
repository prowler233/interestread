"""提取可核对的链接关系，不根据时间先后推断传播影响。"""
import html
import re
from itertools import combinations
from urllib.parse import urlsplit, urlunsplit


def canonical_url(value):
    try:
        p = urlsplit(html.unescape(value).rstrip(".,;。，；"))
        if p.scheme not in ("https", "http") or not p.hostname or p.username or p.password:
            return None
        return urlunsplit((p.scheme.lower(), p.netloc.lower(), p.path or "/", p.query, ""))
    except ValueError:
        return None


def links_in(evidence):
    text = "\n".join(evidence.get(k, "") for k in ("source_excerpt", "content"))
    return {u for raw in re.findall(r'https?://[^\s<>"\x27)\]，。；]+', text)
            if (u := canonical_url(raw))} | set(evidence.get("links", []))


def detect_diffusion(entries):
    relations = []
    for a, b in combinations(entries, 2):
        if a["news_item_id"] == b["news_item_id"] or a["source_id"] == b["source_id"]:
            continue
        al, bl = links_in(a["evidence"]), links_in(b["evidence"])
        au, bu = canonical_url(a["evidence"]["url"]), canonical_url(b["evidence"]["url"])
        for citing, cited, links, url in ((a, b, al, bu), (b, a, bl, au)):
            if url and url in links:
                relations.append({"level": 3, "kind": "direct_link", "citing": citing["ref"],
                    "cited": cited["ref"], "evidence_url": url,
                    "meaning": "原文链接引用；不证明总体影响或首次传播"})
        for url in sorted((al & bl) - {au, bu}):
            relations.append({"level": 3, "kind": "shared_link", "participants": [a["ref"], b["ref"]],
                "evidence_url": url, "meaning": "共享原始链接；无传播方向"})
    unique = {}
    import json
    for relation in relations:
        unique[json.dumps(relation, sort_keys=True)] = relation
    return list(unique.values())

