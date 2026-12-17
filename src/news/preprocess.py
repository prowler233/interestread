"""Workflow 候选资讯的基础过滤与 SimHash 指纹。"""
from collections import Counter
from hashlib import blake2b
import re
import unicodedata

from src.news.relevance import tokenize

# 只匹配较明确的垃圾/乱码信号，避免把正常新闻标题误杀。
_SPAM_MARKERS = re.compile(
    r"(加微信|加微|加v|公众号引流|免费领取|点击领取|日赚|月入过万|兼职刷单|"
    r"网络博彩|在线赌场|办证|代开发票|成人视频|裸聊|色情视频|扫码领红包|"
    r"稳赚不赔|内幕消息|荐股|刷单返利)", re.IGNORECASE)
_MOJIBAKE_MARKERS = ("锟斤拷", "ï¿½", "â€", "Ãƒ", "Ã©", "Ã¨")


def _garbled(text: str) -> bool:
    if "\ufffd" in text or any(marker in text for marker in _MOJIBAKE_MARKERS):
        return True
    controls = sum(1 for char in text
                   if not char.isspace() and unicodedata.category(char) in ("Cc", "Cf", "Cs", "Co", "Cn"))
    return controls >= 3 or (controls and controls / max(1, len(text)) > 0.02)


def basic_filter_reason(item) -> str | None:
    """返回基础过滤原因；None 表示通过。描述为空不视为失败。"""
    title = (getattr(item, "title", "") or "").strip()
    description = (getattr(item, "source_excerpt", "") or "").strip()
    if not title:
        return "标题为空"
    if not any(char.isalnum() for char in title):
        return "标题无有效文字"
    text = f"{title}\n{description}"
    if _garbled(text):
        return "疑似乱码"
    if _SPAM_MARKERS.search(title):
        return "明显垃圾资讯"
    return None


def _token_hash(token: str) -> int:
    return int.from_bytes(blake2b(token.encode("utf-8"), digest_size=8).digest(), "big")


def simhash64(title: str, description: str = "") -> str:
    """对标题 + 描述生成稳定的 16 位十六进制（64 位）SimHash 指纹。"""
    tokens = tokenize(title) + tokenize(description)
    if not tokens:
        return "0000000000000000"
    vector = [0] * 64
    for token, count in Counter(tokens).items():
        hashed = _token_hash(token)
        for bit in range(64):
            vector[bit] += count if (hashed >> bit) & 1 else -count
    fingerprint = 0
    for bit, value in enumerate(vector):
        if value > 0:
            fingerprint |= 1 << bit
    return f"{fingerprint:016x}"


def hamming_distance(left: str | int, right: str | int) -> int:
    """两个 64 位 SimHash（十六进制字符串或整数）的汉明距离。"""
    def value(raw):
        return raw if isinstance(raw, int) else int(raw, 16)
    return (value(left) ^ value(right)).bit_count()
