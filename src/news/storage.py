"""资讯可选来源信息的稀疏存储与内部读取。"""
from datetime import datetime

SOURCE_FIELDS = ("source_item_id", "author", "rank", "source_position", "source_updated_at", "version_summary")
OBSERVATION_FIELDS = ("source_item_id", "rank", "source_position")
PRESERVED_DETAILS = ("author", "source_updated_at", "version_summary")


def source_details(item, fields=SOURCE_FIELDS):
    data = item.model_dump(mode="json", include=set(fields), exclude_none=True, exclude_defaults=True)
    return {key: value for key, value in data.items() if not isinstance(value, str) or value.strip()}


def expand_news(row):
    """业务工具沿用扁平字段；完整正文只能从缓存补齐。"""
    data = dict(row)
    details = data.get("source_details") or {}
    for field in SOURCE_FIELDS:
        data[field] = details.get(field, data.get(field, "" if field == "version_summary" else None))
    if isinstance(data["source_updated_at"], str):
        data["source_updated_at"] = datetime.fromisoformat(data["source_updated_at"])
    data.setdefault("content", "")
    data["content_length"] = len(data["content"])
    return data
