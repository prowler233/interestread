"""本机公开网页读取：严格 URL/DNS 校验、逐跳重定向校验、体积和类型限制。"""
import asyncio
import ipaddress
import re
import socket
from html.parser import HTMLParser
from html import unescape

import httpx

from src.sources.errors import SourceError
from src.news.identity import normalize_url


ALLOWED_CONTENT_TYPES = ("text/html", "application/xhtml+xml", "text/plain")
DEFAULT_TIMEOUT = 15.0
DEFAULT_MAX_BYTES = 2_000_000
DEFAULT_MAX_REDIRECTS = 3
DEFAULT_USER_AGENT = "InterestRead/0.1"


def _global_ip(value):
    return (value.is_global and not value.is_multicast and not value.is_reserved
            and not value.is_private and not value.is_loopback and not value.is_link_local
            and not value.is_unspecified and not getattr(value, "ipv4_mapped", None)
            and not getattr(value, "sixtofour", None))


def validate_public_url(value):
    """只允许不带凭据的公开 HTTP(S) 地址；不依赖调用方已做校验。"""
    try:
        target = value if isinstance(value, httpx.URL) else httpx.URL(str(value))
    except (TypeError, ValueError, httpx.InvalidURL):
        raise ValueError("URL 格式无效") from None
    host = (target.host or "").rstrip(".").lower()
    if (target.scheme not in ("http", "https") or not host or target.userinfo
            or target.username or target.password or "%" in host):
        raise ValueError("仅允许无凭据的公开 HTTP/HTTPS 地址")
    if host == "localhost" or host.endswith((".localhost", ".local", ".internal")):
        raise ValueError("不能读取本机或内网地址")
    try:
        address = ipaddress.ip_address(host.strip("[]"))
    except ValueError:
        address = None
    if address is not None and not _global_ip(address):
        raise ValueError("不能读取私有或保留地址")
    return target


async def resolve_public_url(target):
    """每次请求都重新解析域名并检查全部 IP，连接固定到已检查的 IP。"""
    target = validate_public_url(target)
    port = target.port or (443 if target.scheme == "https" else 80)
    try:
        addresses = await asyncio.get_running_loop().getaddrinfo(
            target.host, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise SourceError("无法解析目标域名") from exc
    ips = []
    for row in addresses:
        raw = row[4][0].split("%", 1)[0]
        try:
            ips.append(ipaddress.ip_address(raw))
        except ValueError:
            raise SourceError("目标地址无效") from None
    if not ips or any(not _global_ip(ip) for ip in ips):
        raise SourceError("目标解析到私有或保留地址，已拒绝")
    # 同时保留域名与证书校验；连接目标固定为已检查的 IP，避免第二次解析漂移。
    return min(ips, key=lambda ip: ip.version), target


class _PageParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.title = []
        self.text = []
        self.meta = {}
        self.paragraphs = []
        self.skip = 0
        self.in_title = False
        self.in_head = False
        self.in_paragraph = 0
        self._paragraph = []

    def handle_starttag(self, tag, attrs):
        tag = tag.lower()
        if tag == "head":
            self.in_head = True
        if tag == "title":
            self.in_title = True
        if tag == "meta":
            values = {key.lower(): value for key, value in attrs if value is not None}
            name = (values.get("property") or values.get("name") or "").lower()
            if name and values.get("content"):
                self.meta.setdefault(name, values["content"].strip())
        if tag == "p":
            self.in_paragraph += 1
            self._paragraph = []
        elif tag == "br" and self.in_paragraph:
            self._paragraph.append(" ")
        if tag in ("script", "style", "noscript", "svg", "template"):
            self.skip += 1
        elif tag in ("p", "br", "div", "article", "section", "li", "h1", "h2", "h3"):
            self.text.append(" ")

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        self.handle_endtag(tag)

    def handle_endtag(self, tag):
        tag = tag.lower()
        if tag == "head":
            self.in_head = False
        if tag == "title":
            self.in_title = False
        if tag in ("script", "style", "noscript", "svg", "template") and self.skip:
            self.skip -= 1
        elif tag in ("p", "div", "article", "section", "li", "h1", "h2", "h3"):
            self.text.append(" ")
        if tag == "p" and self.in_paragraph:
            self.in_paragraph -= 1
            paragraph = " ".join("".join(self._paragraph).split())
            if len(paragraph) >= 20:
                self.paragraphs.append(paragraph)
            self._paragraph = []

    def handle_data(self, data):
        if self.in_title:
            self.title.append(data)
        elif not self.skip and not self.in_head:
            self.text.append(data)
            if self.in_paragraph:
                self._paragraph.append(data)


def _decode(data, content_type):
    match = re.search(r"charset\s*=\s*['\"]?([\w-]+)", content_type, re.I)
    charset = match.group(1) if match else "utf-8"
    try:
        return data.decode(charset, "replace")
    except LookupError:
        return data.decode("utf-8", "replace")


def concise_excerpt(value, limit=500):
    """把页面正文/摘要压成可读短摘要：去 Markdown 链接、标签和 Steam 导航前缀。"""
    text = str(value or "")
    text = re.sub(r"!\[[^\]]*\]\([^)]*\)", " ", text)
    text = re.sub(r"\[[^\]]*\]\([^)]*\)", " ", text)
    text = re.sub(r"<[^>]+>", " ", text)
    text = " ".join(text.split())
    if "All Games >" in text:
        text = text[text.rfind("All Games >"):]
    if text.startswith(("Sign in Store Home", "Store Home Discovery Queue")):
        return ""
    if limit > 0 and len(text) > limit:
        text = text[:limit].rstrip() + "…"
    return text


def extract_page(data, content_type, url):
    """从 HTML/文本响应提取标题、正文和作者/发布时间等元数据。"""
    mime = content_type.split(";", 1)[0].strip().lower()
    text = _decode(data, content_type)
    if mime == "text/plain" and not text.lstrip().startswith(("<!doctype", "<html", "<title", "<body", "<article")):
        lines = [line.strip() for line in text.splitlines() if line.strip()]
        title = (lines[0] if lines else url)[:1000]
        content = text.strip()
        return {"title": title or url, "url": url, "content": content,
                "author": "", "source_excerpt": concise_excerpt(content, 600), "published_at": ""}
    parser = _PageParser()
    parser.feed(text)
    parser.close()
    title = unescape(" ".join("".join(parser.title).split()))
    title = title or parser.meta.get("og:title") or parser.meta.get("twitter:title") or url
    content = " ".join(" ".join(parser.text).split())
    if not content:
        raise SourceError("页面未返回可用正文")
    author = (parser.meta.get("author") or parser.meta.get("article:author") or "").strip()
    published = (parser.meta.get("article:published_time") or parser.meta.get("datepublished")
                 or parser.meta.get("og:published_time") or "").strip()
    description = ""
    for key in ("description", "og:description", "twitter:description"):
        description = concise_excerpt(parser.meta.get(key) or "", 600)
        if description:
            break
    if not description:
        description = concise_excerpt(next((p for p in parser.paragraphs if len(p) >= 20), ""), 600)
    if not description:
        description = concise_excerpt(content, 600)
    return {"title": title[:1000], "url": url, "content": content,
            "author": author[:256], "source_excerpt": description, "published_at": published[:80]}


async def fetch_url_page(raw_url, *, timeout=DEFAULT_TIMEOUT, max_bytes=DEFAULT_MAX_BYTES,
                         max_redirects=DEFAULT_MAX_REDIRECTS, user_agent=DEFAULT_USER_AGENT,
                         transport=None):
    """逐跳校验 URL 与 DNS 后抓取单个公开网页，限制超时、重定向、类型和体积。"""
    requested = normalize_url(str(raw_url))
    target = validate_public_url(requested)
    async with asyncio.timeout(timeout):
        async with httpx.AsyncClient(trust_env=False, timeout=timeout, follow_redirects=False,
                                     transport=transport) as client:
            for hop in range(max_redirects + 1):
                target = validate_public_url(target)
                ip, target = await resolve_public_url(target)
                async with client.stream(
                    "GET", target.copy_with(host=str(ip)),
                    headers={"Host": target.netloc.decode(), "User-Agent": user_agent,
                             "Accept": "text/html,application/xhtml+xml,text/plain;q=0.9",
                             "Accept-Encoding": "identity"},
                    extensions={"sni_hostname": target.raw_host.decode()},
                ) as response:
                    if response.has_redirect_location:
                        if hop >= max_redirects:
                            raise SourceError("页面重定向次数超过上限")
                        location = response.headers.get("location")
                        if not location:
                            raise SourceError("页面重定向缺少目标地址")
                        try:
                            target = httpx.URL(normalize_url(str(target.join(location))))
                        except (ValueError, httpx.InvalidURL):
                            raise SourceError("页面重定向地址无效") from None
                        continue
                    response.raise_for_status()
                    content_type = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
                    if content_type not in ALLOWED_CONTENT_TYPES:
                        raise SourceError("页面内容类型不允许")
                    if response.headers.get("content-encoding", "identity") != "identity":
                        raise SourceError("不支持压缩的页面响应")
                    body = bytearray()
                    if response.is_stream_consumed:
                        # 测试替身等已预读响应：仍应用同样的大小限制。
                        data = response.content
                        if len(data) > max_bytes:
                            raise SourceError("页面响应超过大小限制")
                        body.extend(data)
                    else:
                        async for chunk in response.aiter_raw():
                            if len(body) + len(chunk) > max_bytes:
                                raise SourceError("页面响应超过大小限制")
                            body.extend(chunk)
                    return extract_page(bytes(body), response.headers.get("content-type", ""), requested)
    raise SourceError("页面读取失败")


async def fetch_http_resource(raw_url, *, params=None, headers=None, timeout=DEFAULT_TIMEOUT,
                              max_bytes=DEFAULT_MAX_BYTES, max_redirects=DEFAULT_MAX_REDIRECTS,
                              user_agent=DEFAULT_USER_AGENT, allowed_content_types=None,
                              transport=None):
    """本机执行 NewsNow/RSS 等 HTTP 采集：同样逐跳校验地址、DNS、重定向、超时和体积。"""
    requested = httpx.URL(normalize_url(str(raw_url)))
    if params:
        requested = requested.copy_merge_params(params)
    target = validate_public_url(requested)
    blocked = {"host", "content-length", "accept-encoding"}
    extra = {str(k): str(v) for k, v in (headers or {}).items() if str(k).lower() not in blocked}
    trusted_headers = {"User-Agent": extra.pop("user-agent", extra.pop("User-Agent", user_agent)),
                       "Accept": "*/*", "Accept-Encoding": "identity", **extra}
    async with asyncio.timeout(timeout):
        async with httpx.AsyncClient(trust_env=False, timeout=timeout, follow_redirects=False,
                                     transport=transport) as client:
            for hop in range(max_redirects + 1):
                target = validate_public_url(target)
                ip, target = await resolve_public_url(target)
                async with client.stream(
                    "GET", target.copy_with(host=str(ip)),
                    headers={**trusted_headers, "Host": target.netloc.decode()},
                    extensions={"sni_hostname": target.raw_host.decode()},
                ) as response:
                    if response.has_redirect_location:
                        if hop >= max_redirects:
                            raise SourceError("HTTP 采集重定向次数超过上限")
                        location = response.headers.get("location")
                        if not location:
                            raise SourceError("HTTP 采集重定向缺少目标地址")
                        try:
                            target = httpx.URL(normalize_url(str(target.join(location))))
                        except (ValueError, httpx.InvalidURL):
                            raise SourceError("HTTP 采集重定向地址无效") from None
                        continue
                    response.raise_for_status()
                    content_type = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
                    if allowed_content_types is not None and content_type not in allowed_content_types:
                        raise SourceError("HTTP 采集内容类型不允许")
                    if response.headers.get("content-encoding", "identity") != "identity":
                        raise SourceError("不支持压缩的 HTTP 采集响应")
                    body = bytearray()
                    if response.is_stream_consumed:
                        data = response.content
                        if len(data) > max_bytes:
                            raise SourceError("HTTP 采集响应超过大小限制")
                        body.extend(data)
                    else:
                        async for chunk in response.aiter_raw():
                            if len(body) + len(chunk) > max_bytes:
                                raise SourceError("HTTP 采集响应超过大小限制")
                            body.extend(chunk)
                    return bytes(body), str(target), content_type
    raise SourceError("HTTP 采集失败")
