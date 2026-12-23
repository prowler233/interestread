"""通过筛选的资讯批量写入队列（最多 100 条或 1 秒触发一次）。

只接收筛选通过项，每批独立事务校验执行权。队列只在内存中：崩溃时尚未提交的
数据会丢失并由任务重投重新采集；已提交批次按 run_id + news_item_id 幂等更新。
"""
import asyncio
import inspect
import logging
from dataclasses import dataclass, field

from sqlalchemy import update

from src.db.database import ExecutionLost, guard
from src.db.tables import processing_runs
from src.telemetry.tracing import log_exception_once, span
from src.news.persistence import save_kept_batch

logger = logging.getLogger(__name__)

BATCH_SIZE = 100
FLUSH_INTERVAL_SECONDS = 1.0
QUEUE_MAXSIZE = 1000
WRITE_RETRIES = 3


class PendingWriteError(RuntimeError):
    """入选资讯批量写入失败（保留旧异常名以兼容调用方）。"""


@dataclass
class _FlushRequest:
    done: asyncio.Event = field(default_factory=asyncio.Event)


_STOP = object()


class NewsBatchWriter:
    """按时间或数量阈值写入已筛选记录；每批独立事务并校验执行权。"""

    def __init__(self, sessions, run_id, version, *, batch_size: int = BATCH_SIZE,
                 flush_interval: float = FLUSH_INTERVAL_SECONDS,
                 queue_maxsize: int = QUEUE_MAXSIZE, retries: int = WRITE_RETRIES,
                 retry_delay: float = 0.05, progress=None, on_stored=None):
        if batch_size < 1:
            raise ValueError("每批数量必须大于 0")
        if flush_interval <= 0:
            raise ValueError("刷新间隔必须大于 0")
        if queue_maxsize < 1:
            raise ValueError("队列上限必须大于 0")
        self.sessions = sessions
        self.run_id = run_id
        self.version = version
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.retries = retries
        self.retry_delay = retry_delay
        self.progress = progress
        self.on_stored = on_stored
        self.queue = asyncio.Queue(maxsize=queue_maxsize)
        self._task = None
        self._closing = False
        self.error = None
        self.written_batches = 0
        self.written_items = 0

    async def start(self):
        if self._task is None:
            self._task = asyncio.create_task(self._worker())
        return self

    async def __aenter__(self):
        return await self.start()

    async def __aexit__(self, exc_type, exc, tb):
        if exc_type is None:
            await self.close()
        else:
            await self.abort()

    async def submit(self, position: int, item, outcome=None, signature: str | None = None) -> None:
        if self.error is not None:
            raise self.error
        while True:
            if self.error is not None:
                raise self.error
            if self._task is not None and self._task.done():
                exception = self._task.exception()
                self.error = exception or PendingWriteError("入选资讯写入任务已停止")
                raise self.error
            try:
                await asyncio.wait_for(self.queue.put((int(position), item, outcome, signature)), timeout=0.05)
                return
            except asyncio.TimeoutError:
                continue

    async def put(self, position: int, item, outcome=None, signature: str | None = None) -> None:
        await self.submit(position, item, outcome, signature)

    push = submit

    @property
    def pending_size(self) -> int:
        return self.queue.qsize()

    async def flush(self) -> None:
        """请求写入当前队列中已有条目；等待对应批次提交成功。"""
        if self.error is not None:
            raise self.error
        if self._task is None:
            await self.start()
        request = _FlushRequest()
        await self.queue.put(request)
        await request.done.wait()
        if self.error is not None:
            raise self.error

    async def close(self) -> None:
        """采集结束时强制刷入剩余数据并等待所有批次提交。"""
        if self._task is None:
            return
        task, self._task = self._task, None
        self._closing = True
        if not task.done():
            putter = asyncio.create_task(self.queue.put(_STOP))
            await asyncio.wait({putter, task}, return_when=asyncio.FIRST_COMPLETED)
            if not putter.done():
                putter.cancel()
            try:
                await putter
            except (asyncio.CancelledError, RuntimeError):
                pass
        try:
            await task
        finally:
            self._closing = False
        if task.cancelled():
            raise asyncio.CancelledError
        exception = task.exception()
        if exception is not None:
            raise exception

    async def abort(self) -> None:
        """异常路径取消后台写入，不把未提交的数据当作成功。"""
        task, self._task = self._task, None
        if task is None:
            return
        if not task.done():
            task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass

    async def _flush_with_retry(self, batch) -> None:
        last = None
        for attempt in range(self.retries + 1):
            try:
                with span("workflow.batch_write") as write_span:
                    write_span.set_attribute("workflow.items", len(batch))
                    async with self.sessions.begin() as session:
                        row = await guard(session, self.run_id, self.version)
                        await save_kept_batch(session, self.run_id, batch, owner_id=row["owner_id"])
                        if self.progress:
                            # 观察数与筛选计数同一事务可见，避免 SSE 短暂显示已入库多于已筛选。
                            await session.execute(update(processing_runs).where(
                                processing_runs.c.id == self.run_id).values(summary={
                                    **row["summary"], "progress": dict(self.progress(), version=self.version)}))
                self.written_batches += 1
                self.written_items += len(batch)
                if self.on_stored is not None:
                    result = self.on_stored(batch)
                    if inspect.isawaitable(result):
                        await result
                return
            except ExecutionLost:
                raise
            except Exception as exc:
                last = exc
                if attempt >= self.retries:
                    break
                await asyncio.sleep(self.retry_delay * (2 ** attempt))
                if self.error is not None:
                    raise self.error
        log_exception_once(
            logger, "batch_write_failed", last, run_id=self.run_id, level=logging.WARNING,
            stage="store", request_target=f"run:{self.run_id}", attempts=self.retries + 1,
        )
        raise PendingWriteError("入选资讯批量写入失败") from last

    async def _worker(self) -> None:
        loop = asyncio.get_running_loop()
        buffer = []
        first_buffered_at = None
        try:
            while True:
                timeout = None
                if buffer:
                    timeout = max(0.0, self.flush_interval - (loop.time() - first_buffered_at))
                try:
                    if timeout is None:
                        entry = await self.queue.get()
                    else:
                        entry = await asyncio.wait_for(self.queue.get(), timeout=timeout)
                except asyncio.TimeoutError:
                    if buffer:
                        await self._flush_with_retry(buffer)
                        buffer = []
                        first_buffered_at = None
                    continue
                try:
                    if entry is _STOP:
                        if buffer:
                            await self._flush_with_retry(buffer)
                            buffer = []
                        return
                    if isinstance(entry, _FlushRequest):
                        try:
                            if buffer:
                                await self._flush_with_retry(buffer)
                                buffer = []
                                first_buffered_at = None
                        except BaseException as exc:
                            self.error = exc
                            entry.done.set()
                            raise
                        else:
                            entry.done.set()
                        continue
                    if first_buffered_at is None:
                        first_buffered_at = loop.time()
                    buffer.append(entry)
                    if len(buffer) >= self.batch_size:
                        await self._flush_with_retry(buffer)
                        buffer = []
                        first_buffered_at = None
                finally:
                    self.queue.task_done()
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self.error = exc
            # 唤醒正在等待 flush 的调用方，避免它们永久挂起。
            while True:
                try:
                    pending = self.queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                if isinstance(pending, _FlushRequest):
                    pending.done.set()
                self.queue.task_done()
            raise
