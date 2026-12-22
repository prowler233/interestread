"""个人 Feed 只读取公开地址。每次请求固定已检查的目标 IP，保留原域名验证 TLS。"""
import asyncio
import ipaddress
import socket
from urllib.parse import parse_qsl

import httpx

from src.sources.errors import SourceError


async def download_feed(url, settings):
    target = httpx.URL(str(url))
    async with asyncio.timeout(settings.timeout):
        for _ in range(4):
            if (target.scheme not in ("http", "https") or not target.host or target.userinfo
                    or target.port is not None or "%" in target.host or target.fragment):
                raise SourceError("仅支持标准端口、无凭据的公开 Feed")
            if any(key.casefold() in {"token", "key", "api_key", "apikey", "access_token",
                                      "password", "signature", "auth", "secret"}
                   for key, _ in parse_qsl(target.query.decode())):
                raise SourceError("个人 Feed 不能包含密钥")
            addresses = await asyncio.get_running_loop().getaddrinfo(
                target.host, target.port or (443 if target.scheme == "https" else 80), type=socket.SOCK_STREAM)
            ips = [ipaddress.ip_address(row[4][0]) for row in addresses]
            if not ips or any(not ip.is_global or ip.is_multicast or ip.is_reserved or
                              getattr(ip, "ipv4_mapped", None) or getattr(ip, "sixtofour", None)
                              for ip in ips):
                raise SourceError("Feed 地址不可访问")
            ip = min(ips, key=lambda value: value.version)
            async with httpx.AsyncClient(trust_env=False, timeout=settings.timeout) as client:
                async with client.stream("GET", target.copy_with(host=str(ip)),
                        headers={"Host": target.netloc.decode(), "User-Agent": settings.user_agent,
                                 "Accept-Encoding": "identity"},
                        extensions={"sni_hostname": target.raw_host.decode()}) as response:
                    if response.has_redirect_location:
                        target = target.join(response.headers["location"])
                        continue
                    response.raise_for_status()
                    if response.headers.get("content-encoding", "identity") != "identity":
                        raise SourceError("不支持压缩的个人 Feed")
                    data = bytearray()
                    async for chunk in response.aiter_raw():
                        if len(data) + len(chunk) > settings.max_response_bytes:
                            raise SourceError("Feed 超出大小限制")
                        data.extend(chunk)
                    return bytes(data), str(target), 1
    raise SourceError("Feed 重定向过多")
