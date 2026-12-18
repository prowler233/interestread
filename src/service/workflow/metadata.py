"""Workflow 元数据补全：只有标题或摘要缺失时，才按 URL 读取页面补字段。"""
from src.news.parse import NewsItem


def needs_url_metadata(item: NewsItem) -> bool:
    return not (item.title or "").strip() or not (item.source_excerpt or "").strip()


def apply_url_metadata(item: NewsItem, page: dict) -> NewsItem:
    """只补空缺字段，已有标题或摘要永不覆盖。"""
    updates = {}
    if not (item.title or "").strip():
        title = str(page.get("title") or "").strip()
        if title:
            updates["title"] = title[:1000]
    if not (item.source_excerpt or "").strip():
        from src.news.page_fetch import concise_excerpt
        excerpt = str(page.get("source_excerpt") or "").strip()
        if not excerpt:
            excerpt = concise_excerpt(page.get("content") or "", 600)
        if excerpt:
            updates["source_excerpt"] = excerpt[:1000]
    return item.model_copy(update=updates) if updates else item


async def fetch_url_metadata(crawl, url):
    """复用当前用户的本机 URL 读取能力；不把个人任务的 URL 交给服务器抓取。"""
    from src.service import device_service
    from src.service.workflow.stage import current_stage

    token = current_stage.set(None)
    try:
        return await device_service.request_local_url(
            crawl, str(url), timeout=getattr(crawl, "local_fetch_timeout", 15.0))
    finally:
        current_stage.reset(token)
