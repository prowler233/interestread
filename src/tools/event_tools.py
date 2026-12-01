"""只读事件工具：查询已有事件，分页读取已关联的来源证据。"""
from uuid import UUID

from pydantic import Field

from src.agent.models import StrictModel
from src.agent.tools import Tool, ToolRegistry
from src.service.event_service import get_event_evidence, list_events


class EventSearchArgs(StrictModel):
    query: str = Field(min_length=1, max_length=200)
    limit: int = Field(default=5, ge=1, le=10)
    offset: int = Field(default=0, ge=0, le=10000)


class EventReadArgs(StrictModel):
    event_id: UUID
    limit: int = Field(default=3, ge=1, le=5)
    offset: int = Field(default=0, ge=0, le=10000)


class EventTools(ToolRegistry):
    def __init__(self, sessions, *, owner_id=None):
        self.sessions = sessions
        self.owner_id = owner_id
        super().__init__((
            Tool(name="search_events", description="按事件标题关键词查询本站已有事件；不创建或刷新事件，支持分页。",
                 arguments=EventSearchArgs, execute=self.search),
            Tool(name="read_event", description="分页读取事件身份及已关联证据版本；来源内容可引用，关联判断为已有分析结果，尚未独立核实。不会刷新事件。",
                 arguments=EventReadArgs, execute=self.read),
        ))

    async def search(self, args):
        page = await list_events(self.sessions, args.limit, args.offset, query=args.query, owner_id=self.owner_id)
        return {**page, "items": [{"event_id": row["id"], "title": row["title"][:1000],
            "updated_at": row["updated_at"]} for row in page["items"]], "scope": "本站已建立的事件"}

    async def read(self, args):
        page = await get_event_evidence(self.sessions, args.event_id, limit=args.limit, offset=args.offset, owner_id=self.owner_id)
        items = []
        for row in page["items"]:
            evidence = row["evidence"]
            items.append({"news_item_id": row["news_item_id"], "url": evidence["url"],
                "title": evidence["title"][:1000], "source_excerpt": evidence["source_excerpt"][:500],
                "content": evidence["content"][:1500], "fingerprint": row["fingerprint"],
                "analyzed_at": row["analyzed_at"], "published_at": evidence.get("published_at"),
                "sources": evidence.get("sources", {}), "relation": row["decision"]["relation"]})
        return {**page, "items": items, "scope": "已保存的事件证据版本，可能早于当前正文；需完整当前正文时调用 read_news。观察先后不证明传播因果。"}
