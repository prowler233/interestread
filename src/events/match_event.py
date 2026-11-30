"""依据固定事件身份匹配资讯，并校验引用是否逐字来自原文。"""
from src.events.extract_event import Claim, Decision


async def match_event(identity, evidence, client=None, catalog=None):
    text = "\n".join(evidence[k] for k in ("title", "source_excerpt", "content"))
    if client is not None:
        result = await client.complete({"stage": "match", "identity": identity.model_dump(),
            "article": evidence, "catalog": catalog or {}}, Decision)
        result = Decision.model_validate(result.model_dump())
    else:
        related = (all(a.casefold() in text.casefold() for a in identity.anchors)
                   and not any(a.casefold() in text.casefold() for a in identity.excluded_anchors))
        result = Decision(related=related, relation="discussion" if related else "unrelated",
            reason="规则模式：固定锚点完整匹配；未做语义事实提取",
            themes=[Claim(key=evidence["title"][:120], summary=evidence["title"][:600],
                          quote=evidence["title"][:1200])] if related else [])
    if result.related == (result.relation == "unrelated"):
        raise ValueError("Inconsistent relation")
    if not result.related and (result.facts or result.themes):
        raise ValueError("Unrelated decision contains claims")
    if any(c.quote not in text for c in [*result.facts, *result.themes]):
        raise ValueError("Claim is not supported by input evidence")
    return result

