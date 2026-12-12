from __future__ import annotations

import asyncio
import logging
import uuid
from dataclasses import dataclass
from typing import Awaitable, Callable, Dict, List, Optional

from app.config import Settings
from app.database import Database
from app.models import DownloadTask, TaskSource, TaskStatus, now_iso

logger = logging.getLogger(__name__)

ProgressNotifier = Callable[[DownloadTask, bool], Awaitable[None]]
TaskExecutor = Callable[[DownloadTask, asyncio.Event, ProgressNotifier], Awaitable[None]]


class TaskCancelledError(Exception):
    """Raised when a user cancels an active or queued download task."""


@dataclass
class _RunningEntry:
    task: DownloadTask
    cancel_event: asyncio.Event
    asyncio_task: Optional[asyncio.Task] = None


class TaskManager:
    def __init__(self, settings: Settings, db: Database) -> None:
        self.settings = settings
        self.db = db
        self._semaphores: Dict[TaskSource, asyncio.Semaphore] = {}
        self._active: Dict[str, _RunningEntry] = {}
        self._executors: Dict[TaskSource, TaskExecutor] = {}
        self._status_listeners: List[ProgressNotifier] = []

    def _get_semaphore(self, source: TaskSource) -> asyncio.Semaphore:
        sem = self._semaphores.get(source)
        if sem is None:
            limit = (
                self.settings.max_concurrent_tg
                if source == TaskSource.TELEGRAM
                else self.settings.max_concurrent_twitter
            )
            sem = asyncio.Semaphore(limit)
            self._semaphores[source] = sem
        return sem

    @staticmethod
    def new_task_id() -> str:
        return uuid.uuid4().hex[:10]

    def register_executor(self, source: TaskSource, executor: TaskExecutor) -> None:
        self._executors[source] = executor

    def add_status_listener(self, listener: ProgressNotifier) -> None:
        if listener not in self._status_listeners:
            self._status_listeners.append(listener)

    def remove_status_listener(self, listener: ProgressNotifier) -> None:
        if listener in self._status_listeners:
            self._status_listeners.remove(listener)

    def refresh_concurrency(self) -> None:
        """Reset semaphores when idle so updated concurrency limits take effect."""
        for src in (TaskSource.TELEGRAM, TaskSource.TWITTER):
            has_running = any(e.task.source == src for e in self._active.values())
            if not has_running:
                self._semaphores.pop(src, None)

    async def notify_status(self, task: DownloadTask, force: bool = False) -> None:
        for listener in self._status_listeners:
            try:
                await listener(task, force)
            except Exception as exc:
                logger.debug("状态监听回调失败 (%s): %s", task.id, exc)

    def get_active_tasks(self) -> List[DownloadTask]:
        return [entry.task for entry in self._active.values()]

    def find_active_by_dedup_key(self, dedup_key: str) -> Optional[DownloadTask]:
        if not dedup_key:
            return None
        for entry in self._active.values():
            if entry.task.dedup_key == dedup_key and not entry.task.status.is_terminal:
                return entry.task
        return None

    def is_active(self, task_id: str) -> bool:
        return task_id in self._active

    async def submit(self, task: DownloadTask) -> DownloadTask:
        if task.source not in self._executors:
            raise RuntimeError(f"未注册任务执行器: {task.source}")

        task.status = TaskStatus.QUEUED
        task.error_message = ""
        task.finished_at = None
        await self.db.upsert_task(task)

        cancel_event = asyncio.Event()
        entry = _RunningEntry(task=task, cancel_event=cancel_event)
        self._active[task.id] = entry

        await self.notify_status(task, force=True)

        entry.asyncio_task = asyncio.create_task(
            self._run_worker(entry), name=f"dl-{task.source.value}-{task.id}"
        )
        return task

    async def cancel(self, task_id: str) -> bool:
        entry = self._active.get(task_id)
        if not entry:
            return False

        task = entry.task
        logger.info("收到取消任务请求: %s (%s)", task_id, task.title)
        entry.cancel_event.set()

        # Immediately mark cancelled & push Telegram card update outside the worker task
        task.status = TaskStatus.CANCELLED
        task.speed_bps = 0.0
        task.error_message = "已手动取消"
        task.finished_at = now_iso()
        await self.db.upsert_task(task)
        await self.notify_status(task, force=True)

        if entry.asyncio_task and not entry.asyncio_task.done():
            entry.asyncio_task.cancel()
        return True

    async def retry(self, task_id: str) -> Optional[DownloadTask]:
        if task_id in self._active:
            return self._active[task_id].task

        task = await self.db.get_task(task_id)
        if not task:
            return None

        task.status = TaskStatus.QUEUED
        task.completed_items = 0
        task.downloaded_bytes = 0
        task.total_bytes = 0
        task.speed_bps = 0.0
        task.saved_files = []
        task.error_message = ""
        task.finished_at = None

        logger.info("重新入队任务: %s (%s)", task.id, task.title)
        return await self.submit(task)

    async def shutdown(self) -> None:
        entries = list(self._active.values())
        for entry in entries:
            entry.task.error_message = "服务重启导致任务中断，可点击重试"
            entry.cancel_event.set()
            if entry.asyncio_task and not entry.asyncio_task.done():
                entry.asyncio_task.cancel()
        if entries:
            await asyncio.gather(
                *(e.asyncio_task for e in entries if e.asyncio_task is not None),
                return_exceptions=True,
            )

    async def _run_worker(self, entry: _RunningEntry) -> None:
        task = entry.task
        executor = self._executors[task.source]
        sem = self._get_semaphore(task.source)

        try:
            async with sem:
                if entry.cancel_event.is_set():
                    raise TaskCancelledError("任务在排队阶段已取消")

                task.status = TaskStatus.DOWNLOADING
                task.speed_bps = 0.0
                await self.db.upsert_task(task)
                await self.notify_status(task, force=True)

                await executor(task, entry.cancel_event, self.notify_status)

                if entry.cancel_event.is_set():
                    raise TaskCancelledError("任务已被用户取消")

                if task.status != TaskStatus.SKIPPED:
                    task.status = TaskStatus.COMPLETED
                task.speed_bps = 0.0
                task.finished_at = now_iso()
                await self.db.upsert_task(task)
                logger.info(
                    "任务完成 [%s] %s -> %d 个文件",
                    task.id,
                    task.title,
                    len(task.saved_files),
                )
                await self.notify_status(task, force=True)

        except (asyncio.CancelledError, TaskCancelledError):
            task.status = TaskStatus.CANCELLED
            task.speed_bps = 0.0
            if not task.error_message:
                task.error_message = "已手动取消"
            task.finished_at = task.finished_at or now_iso()
            # Shield DB write & Telegram card update so cancellation never interrupts them
            await asyncio.shield(self.db.upsert_task(task))
            logger.info("任务已取消 [%s] %s", task.id, task.title)
            await asyncio.shield(self.notify_status(task, force=True))

        except Exception as exc:
            task.status = TaskStatus.FAILED
            task.speed_bps = 0.0
            task.error_message = str(exc) or exc.__class__.__name__
            task.finished_at = now_iso()
            await asyncio.shield(self.db.upsert_task(task))
            logger.exception("任务失败 [%s] %s: %s", task.id, task.title, exc)
            await asyncio.shield(self.notify_status(task, force=True))

        finally:
            self._active.pop(task.id, None)
