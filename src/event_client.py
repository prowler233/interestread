"""事件 HTTP 客户端，复用调用方已配置认证及超时的连接。"""
from uuid import UUID, uuid4

import httpx

from src.schemas import TrackInvestigation, EventRefresh


class EventClient:
    def __init__(self, client: httpx.AsyncClient):
        self.client = client

    async def create(self, body: TrackInvestigation):
        return await self._submit("/api/events", body)

    async def refresh(self, event_id: UUID, *, run_id: UUID | None = None):
        return await self._submit(f"/api/events/{UUID(str(event_id))}/refresh", EventRefresh(run_id=run_id))

    async def _submit(self, path, body):
        # 一次调用代表一次操作。响应丢失时重发原请求，不重新生成任务 ID。
        payload = body.model_dump(mode="json")
        if isinstance(body,EventRefresh):
            payload["run_id"] = str(body.run_id or uuid4())
        try:
            response = await self.client.post(path, json=payload)
        except httpx.TransportError:
            response = None
        if response is None or response.status_code in (502, 503, 504):
            response = await self.client.post(path, json=payload)
        response.raise_for_status()
        return response.json()
