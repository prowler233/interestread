"""Workflow 候选资讯的基础过滤。"""
import re
import unicodedata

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
