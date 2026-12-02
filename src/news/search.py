"""库内轻量文本检索规则：显式拆词、字段加权与原文命中片段。"""
import re

FIELD_WEIGHTS = {"title": 20, "source_excerpt": 8, "content": 3}


def query_terms(query):
    """按空白或中英文逗号分词，不推断中文词义或隐式扩展同义词。"""
    terms = list(dict.fromkeys(term.lower() for term in re.split(r"[\s,，、;；]+", query.strip()) if term))
    if not terms or len(terms) > 12:
        raise ValueError("查询需要 1～12 个词，用空格或逗号分隔")
    return terms


def search_fields(search_field):
    if search_field == "all":
        return tuple(FIELD_WEIGHTS)
    if search_field not in ("title", "content"):
        raise ValueError("未知的资讯搜索范围")
    return (search_field,)


def relevance(row, terms, fields):
    score = 0
    for term in terms:
        weights = [FIELD_WEIGHTS[field] for field in fields if term in (row.get(field) or "").lower()]
        if weights:
            score += 1000 + sum(weights)
    return score


def rank_key(row):
    stamp = row.get("last_seen_at") or row.get("observed_at")
    return (-row["relevance"], -stamp.timestamp() if stamp is not None else float("inf"), str(row["id"]))


def search_hit(row, terms, fields, *, content_only=False):
    """仅返回原文连续片段；匹配正文片段也作为 content 交付，沿用现有引用校验。"""
    choices = [(sum(term in (row.get(field) or "").lower() for term in terms),
                FIELD_WEIGHTS[field], field) for field in fields]
    _, _, field = max(choices)
    def excerpt_for(name):
        text = row.get(name) or ""
        matches = [match.start() for term in terms
                   if (match := re.search(re.escape(term), text, flags=re.IGNORECASE))]
        start = max(0, min(matches, default=0) - 80)
        return text[start:start + 400] if matches else ""

    excerpt = excerpt_for(field)
    body_excerpt = excerpt_for("content") if "content" in fields else ""
    source_excerpt = excerpt_for("source_excerpt") if "source_excerpt" in fields else ""
    output = {"news_item_id": str(row["id"]), "url": str(row["url"]),
            "title": row["title"][:1000],
            "source_excerpt": source_excerpt or row["source_excerpt"][:500],
            "content": body_excerpt or (row.get("content") or "")[:400] if content_only else body_excerpt,
            "published_at": row.get("published_at"), "source_id": row["source_id"],
            "filter_status": row["filter_status"], "relevance": row["relevance"],
            "matched_terms": [term for term in terms if any(term in (row.get(name) or "").lower() for name in fields)]}
    if not content_only:
        # 既有任务沿用原结果，避免恢复时改变已保存工具协议。
        output.update(match_field=field, match_excerpt=excerpt, content_available=bool(row.get("content")))
    return output
