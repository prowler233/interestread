"""所属业务的 HTTP 接口。"""
from fastapi import APIRouter, Depends, Request
from src.api.auth import authenticate


router = APIRouter(dependencies=[Depends(authenticate)])


@router.get("/workflow/progress", tags=["任务"])
async def stream_workflow_progress(request: Request):
    """短周期重连以重新校验会话，每次推送完整快照，断线后无需回放。"""
    import asyncio
    import json
    from fastapi.responses import StreamingResponse
    from src.tasks.runs import workflow_progress

    async def events():
        previous = None
        for tick in range(30):
            if await request.is_disconnected():
                return
            data = await workflow_progress(request.app.state.sessions, request.state.owner_id)
            if data != previous:
                yield "data: " + json.dumps(data) + "\n\n"
                previous = data
            elif tick % 10 == 0:
                yield ": keepalive\n\n"
            await asyncio.sleep(1 if data["active"] else 2)

    return StreamingResponse(events(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})

