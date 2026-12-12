from __future__ import annotations

import asyncio
import logging
import signal
import time

import uvicorn

from app.bot import BotController
from app.config import Settings
from app.database import Database
from app.logging_setup import setup_logging
from app.models import TaskSource
from app.task_manager import TaskManager
from app.twitter_downloader import TwitterDownloader
from app.web import create_web_app

logger = logging.getLogger(__name__)


def _prune_stale_temp_files(temp_dir, max_age_hours: float = 72.0) -> None:
    """Clean up orphaned partial checkpoints older than 72 hours while keeping recent resumable downloads."""
    if not temp_dir.exists():
        return
    cutoff = time.time() - max_age_hours * 3600.0
    removed = 0
    for item in temp_dir.iterdir():
        try:
            if item.is_file() and item.stat().st_mtime < cutoff:
                item.unlink()
                removed += 1
        except OSError:
            pass
    if removed:
        logger.info("已清理 %d 个超过 %.0f 小时的过期临时缓存文件", removed, max_age_hours)


async def run() -> None:
    settings = Settings.from_env()
    setup_logging(settings.log_level)
    settings.ensure_directories()
    _prune_stale_temp_files(settings.temp_dir)

    db = Database(settings.db_path)
    await db.connect()
    interrupted_tasks = await db.mark_interrupted_tasks()
    if interrupted_tasks:
        logger.info(
            "已将上次重启中断的 %d 个任务标记为已取消（支持一键重试）",
            len(interrupted_tasks),
        )

    task_manager = TaskManager(settings, db)
    twitter_downloader = TwitterDownloader(settings, db)
    task_manager.register_executor(TaskSource.TWITTER, twitter_downloader.execute)

    bot_controller = BotController(settings, db, task_manager)

    web_app = create_web_app(
        settings=settings,
        db=db,
        task_manager=task_manager,
        bot_status_provider=bot_controller.get_status,
        bot_reconnect_handler=bot_controller.reconnect,
    )

    uvicorn_config = uvicorn.Config(
        web_app,
        host=settings.web_host,
        port=settings.web_port,
        log_level="warning",
        access_log=False,
    )
    web_server = uvicorn.Server(uvicorn_config)

    stop_event = asyncio.Event()

    def _trigger_shutdown() -> None:
        logger.info("收到退出信号，正在优雅关闭服务...")
        stop_event.set()
        web_server.should_exit = True

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _trigger_shutdown)
        except NotImplementedError:
            pass

    # Attempt initial Telegram connection (non-fatal if not configured yet)
    await bot_controller.reconnect()
    if interrupted_tasks:
        await bot_controller.sync_tasks(interrupted_tasks)
    logger.info("Web 管理面板启动于 http://%s:%d", settings.web_host, settings.web_port)

    web_task = asyncio.create_task(web_server.serve(), name="web-server")
    stop_task = asyncio.create_task(stop_event.wait(), name="stop-waiter")

    try:
        done, _ = await asyncio.wait(
            {web_task, stop_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for t in done:
            if t is not stop_task and not t.cancelled():
                exc = t.exception()
                if exc:
                    logger.error("Web 服务异常退出: %s", exc)
    finally:
        web_server.should_exit = True
        await task_manager.shutdown()
        await bot_controller.stop()
        for t in (web_task, stop_task):
            if not t.done():
                t.cancel()
        await asyncio.gather(web_task, stop_task, return_exceptions=True)
        await db.close()
        logger.info("服务已安全退出")


def main() -> None:
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
