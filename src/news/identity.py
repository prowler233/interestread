"""生成归属范围内稳定的资讯身份 ID。"""
from uuid import NAMESPACE_URL, UUID, uuid5

from urllib.parse import unquote_plus, urlsplit, urlunsplit
from src.news.models import NewsItem


def item_identity(item: NewsItem, owner_id: UUID | None = None) -> UUID:
    url = getattr(item, "url", item)
    key = normalize_url(url)
    return uuid5(NAMESPACE_URL if owner_id is None else UUID(str(owner_id)), key)


# 仅移除点击归因参数，保留文章 ID 等业务查询参数。
TRACKING_PARAMS = frozenset({
    "fbclid", "gclid", "dclid", "gbraid", "wbraid", "msclkid", "yclid",
    "mc_cid", "mc_eid", "igshid", "mkt_tok", "spm", "scm", "scid",
    "share_token", "_hsenc", "_hsmi", "vero_id", "oly_enc_id", "oly_anon_id",
})


def normalize_url(value) -> str:
    """统一 URL 规范化：仅做保守清理，保留路径大小写和业务查询参数。"""
    if hasattr(value, "geturl"):
        value = value.geturl()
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
        userinfo = parts.username + (f":{parts.password}" if parts.password is not None else "")
        host = userinfo + "@" + host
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

