from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from app import __version__
from app.config import Settings
from app.database import Database
from app.logging_setup import log_buffer
from app.models import DownloadTask, TaskSource, TaskStatus
from app.task_manager import TaskManager
from app.utils import (
    extract_candidate_urls,
    format_bytes,
    get_disk_usage_info,
    inspect_cookies_file,
    resolve_tco_url,
    sanitize_filename,
)

logger = logging.getLogger(__name__)

STATIC_DIR = Path(__file__).resolve().parent / "static"


class CookiePayload(BaseModel):
    content: str


class TwitterSubmitPayload(BaseModel):
    url: str


class SettingsPayload(BaseModel):
    tg_api_id: str = ""
    tg_api_hash: str = ""
    tg_bot_token: str = ""
    allowed_user_ids: str = ""
    download_dir: str = ""
    proxy_url: str = ""
    max_concurrent_tg: int = 2
    max_concurrent_twitter: int = 2
    tg_download_workers: int = 6


def create_web_app(
    settings: Settings,
    db: Database,
    task_manager: TaskManager,
    bot_status_provider: Optional[Callable[[], Dict[str, Any]]] = None,
    bot_reconnect_handler: Optional[Callable[[], Awaitable[Dict[str, Any]]]] = None,
) -> FastAPI:
    app = FastAPI(title="Media Saver", version=__version__)
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html")

    @app.get("/api/overview")
    async def api_overview() -> Dict[str, Any]:
        stats = await db.get_stats()
        stats["total_bytes_human"] = format_bytes(stats["total_bytes"])
        active = [t.to_dict() for t in task_manager.get_active_tasks()]
        disk = get_disk_usage_info(settings.download_dir)
        cookie = inspect_cookies_file(settings.cookies_file)
        bot_status = (
            bot_status_provider()
            if bot_status_provider
            else {
                "connected": False,
                "username": "",
                "bot_id": None,
                "allowed_users_count": len(settings.allowed_user_ids),
                "error": "",
            }
        )
        return {
            "version": __version__,
            "bot": bot_status,
            "stats": stats,
            "disk": disk,
            "cookie": cookie,
            "active_tasks": active,
            "config": {
                "download_dir": str(settings.download_dir),
                "max_concurrent_tg": settings.max_concurrent_tg,
                "max_concurrent_twitter": settings.max_concurrent_twitter,
                "tg_download_workers": settings.tg_download_workers,
                "proxy_url": settings.proxy_url,
            },
        }

    @app.get("/api/settings")
    async def api_get_settings() -> Dict[str, Any]:
        bot_status = (
            bot_status_provider()
            if bot_status_provider
            else {"connected": False, "username": "", "bot_id": None, "error": ""}
        )
        return {
            "settings": settings.to_editable_dict(),
            "bot": bot_status,
        }

    @app.put("/api/settings")
    async def api_save_settings(payload: SettingsPayload) -> Dict[str, Any]:
        old_conn_sig = (
            settings.tg_api_id,
            settings.tg_api_hash,
            settings.tg_bot_token,
            settings.proxy_url,
        )
        try:
            data = payload.model_dump() if hasattr(payload, "model_dump") else payload.dict()
            settings.apply_updates(data)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"保存配置失败: {exc}")

        task_manager.refresh_concurrency()
        new_conn_sig = (
            settings.tg_api_id,
            settings.tg_api_hash,
            settings.tg_bot_token,
            settings.proxy_url,
        )
        current_bot = (
            bot_status_provider()
            if bot_status_provider is not None
            else {"connected": False, "username": "", "error": ""}
        )
        need_reconnect = (new_conn_sig != old_conn_sig) or not current_bot.get("connected")

        bot_status: Dict[str, Any] = current_bot
        if need_reconnect and bot_reconnect_handler is not None:
            logger.info("连接凭证或代理已变更，正在重连 Telegram Bot...")
            bot_status = await bot_reconnect_handler()
        else:
            logger.info("已通过 Web 面板热更新运行参数（保持 Bot 在线连接，不中断当前下载）")

        return {
            "ok": True,
            "settings": settings.to_editable_dict(),
            "bot": bot_status,
        }

    @app.post("/api/bot/reconnect")
    async def api_reconnect_bot() -> Dict[str, Any]:
        if bot_reconnect_handler is None:
            raise HTTPException(status_code=400, detail="当前模式不支持重连")
        bot_status = await bot_reconnect_handler()
        return {"ok": True, "bot": bot_status}

    @app.get("/api/tasks")
    async def api_list_tasks(
        source: str = Query("all"),
        status: str = Query("all"),
        q: str = Query(""),
        limit: int = Query(50, ge=1, le=200),
        offset: int = Query(0, ge=0),
    ) -> Dict[str, Any]:
        tasks, total = await db.list_tasks(
            source=source,
            status=status,
            query=q,
            limit=limit,
            offset=offset,
        )
        active_map = {t.id: t for t in task_manager.get_active_tasks()}
        items = [
            (active_map[t.id] if t.id in active_map else t).to_dict() for t in tasks
        ]
        return {"total": total, "items": items}

    @app.post("/api/twitter/submit")
    async def api_submit_twitter(payload: TwitterSubmitPayload) -> Dict[str, Any]:
        direct_tweets, short_urls = extract_candidate_urls(payload.url)
        tweets = list(direct_tweets)
        seen_ids = {tid for _, tid, _ in tweets}

        for short in short_urls:
            resolved = await resolve_tco_url(short, proxy_url=settings.proxy_url)
            if resolved and resolved[1] not in seen_ids:
                seen_ids.add(resolved[1])
                tweets.append(resolved)

        if not tweets:
            raise HTTPException(status_code=400, detail="未识别到有效的 Twitter/X 推文链接")

        created = []
        for canonical_url, tweet_id, author_hint in tweets:
            existing_active = task_manager.find_active_by_dedup_key(f"tw:{tweet_id}")
            if existing_active is not None:
                created.append(existing_active.to_dict())
                continue
            author_label = sanitize_filename(
                author_hint if author_hint != "i" else "twitter",
                max_len=28,
                fallback="twitter",
            )
            title = (
                f"@{author_label} ({tweet_id})"
                if author_hint != "i"
                else f"推文 {tweet_id}"
            )
            task = DownloadTask(
                id=task_manager.new_task_id(),
                source=TaskSource.TWITTER,
                status=TaskStatus.QUEUED,
                title=title,
                source_label=author_label,
                dedup_key=f"tw:{tweet_id}",
                url=canonical_url,
                total_items=1,
            )
            await task_manager.submit(task)
            created.append(task.to_dict())

        return {"ok": True, "tasks": created}

    @app.post("/api/tasks/{task_id}/cancel")
    async def api_cancel_task(task_id: str) -> Dict[str, Any]:
        ok = await task_manager.cancel(task_id)
        if not ok:
            raise HTTPException(status_code=404, detail="任务未处于活跃状态或不存在")
        return {"ok": True, "task_id": task_id}

    @app.post("/api/tasks/{task_id}/retry")
    async def api_retry_task(task_id: str) -> Dict[str, Any]:
        task = await task_manager.retry(task_id)
        if not task:
            raise HTTPException(status_code=404, detail="未找到该历史任务")
        return {"ok": True, "task": task.to_dict()}

    @app.delete("/api/tasks/{task_id}")
    async def api_delete_task(task_id: str) -> Dict[str, Any]:
        if task_manager.is_active(task_id):
            raise HTTPException(status_code=400, detail="请先取消正在运行的任务再删除记录")
        deleted = await db.delete_task(task_id)
        if not deleted:
            raise HTTPException(status_code=404, detail="记录不存在")
        return {"ok": True, "task_id": task_id}

    @app.get("/api/cookies")
    async def api_get_cookies() -> Dict[str, Any]:
        info = inspect_cookies_file(settings.cookies_file)
        content = ""
        if settings.cookies_file.is_file():
            content = settings.cookies_file.read_text(encoding="utf-8", errors="replace")
        return {"info": info, "content": content}

    @app.put("/api/cookies")
    async def api_save_cookies(payload: CookiePayload) -> Dict[str, Any]:
        settings.cookies_file.parent.mkdir(parents=True, exist_ok=True)
        content = payload.content.strip()
        if not content:
            if settings.cookies_file.exists():
                settings.cookies_file.unlink()
            logger.info("通过 Web 面板清空了 Twitter cookies.txt")
            return {"ok": True, "info": inspect_cookies_file(settings.cookies_file)}

        tmp = settings.cookies_file.with_suffix(".tmp")
        tmp.write_text(content + "\n", encoding="utf-8")
        tmp.replace(settings.cookies_file)
        info = inspect_cookies_file(settings.cookies_file)
        logger.info("通过 Web 面板更新了 Twitter cookies.txt (%s 条)", info["line_count"])
        return {"ok": True, "info": info}

    @app.delete("/api/cookies")
    async def api_delete_cookies() -> Dict[str, Any]:
        if settings.cookies_file.exists():
            settings.cookies_file.unlink()
            logger.info("通过 Web 面板删除了 Twitter cookies.txt")
        return {"ok": True, "info": inspect_cookies_file(settings.cookies_file)}

    @app.get("/api/logs")
    async def api_get_logs(
        level: str = Query("ALL"),
        limit: int = Query(200, ge=10, le=600),
    ) -> Dict[str, Any]:
        return {"items": log_buffer.get_logs(level=level, limit=limit)}

    @app.delete("/api/logs")
    async def api_clear_logs() -> Dict[str, Any]:
        log_buffer.clear()
        return {"ok": True}

    return app
