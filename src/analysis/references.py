"""用户选中的库内线索：按当前账户核查，不将条目内容提升为系统指令。"""
from src.news.library import require_news_item


async def selected_news(sessions, ids, *, owner_id):
    result = []
    for news_id in dict.fromkeys(ids):
        item = await require_news_item(sessions, news_id, owner_id=owner_id)
        result.append({"news_item_id": str(news_id), "title": item["title"]})
    return result
