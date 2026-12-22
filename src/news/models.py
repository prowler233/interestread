"""各采集渠道共用的资讯模型；设备回传仅是它的有界传输形式。"""
from datetime import UTC, datetime
from typing import Literal

from pydantic import AwareDatetime, BaseModel, Field, HttpUrl, model_validator

Channel = Literal["newsnow", "feed", "opencli", "web"]


class NewsItem(BaseModel):
    @model_validator(mode="before")
    @classmethod
    def unpack_source_details(cls, value):
        if hasattr(value, "get") and value.get("source_details"):
            return {**dict(value), **value["source_details"]}
        return value

    channel: Channel
    source: str
    # 来源可暂缺标题；Workflow 的基础过滤会排除空标题，不额外请求页面补字段。
    title: str = ""
    url: HttpUrl
    source_item_id: str | None = None
    # Server-attached query provenance; device payloads cannot set these fields.
    search_query: str | None = None
    search_tags: list[str] = Field(default_factory=list)
    source_excerpt: str = ""
    content: str = ""
    author: str | None = None
    published_at: datetime | None = None
    rank: int | None = None
    source_position: int | None = None
    source_updated_at: datetime | None = None
    version_summary: str = ""
    observed_at: AwareDatetime | None = Field(default_factory=lambda: datetime.now(UTC))
