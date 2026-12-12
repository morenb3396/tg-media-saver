from __future__ import annotations

import asyncio
import logging
import shutil
import time
from datetime import datetime
from pathlib import Path
from typing import Any, List, Optional, Tuple

from telethon import TelegramClient
from telethon.tl.types import (
    DocumentAttributeAnimated,
    DocumentAttributeFilename,
    DocumentAttributeSticker,
    DocumentAttributeVideo,
)

from app.config import Settings
from app.database import Database
from app.fast_telethon import cleanup_checkpoint_files, fast_download_document
from app.models import DownloadTask, TaskSource, TaskStatus
from app.task_manager import ProgressNotifier, TaskCancelledError
from app.translator import build_translated_caption_stem, sanitize_caption_filename
from app.utils import (
    MEDIA_EXTENSIONS,
    MIME_TO_EXT,
    atomic_move_file,
    build_monthly_dir,
    make_unique_path,
    sanitize_filename,
)

logger = logging.getLogger(__name__)


def is_cookie_upload(message: Any) -> bool:
    """Return True if the user sent a cookies.txt file to update Twitter cookies."""
    doc = getattr(message, "document", None)
    if not doc:
        return False
    filename = ""
    for attr in getattr(doc, "attributes", None) or []:
        if isinstance(attr, DocumentAttributeFilename):
            filename = (attr.file_name or "").strip().lower()
            break
    caption = (getattr(message, "raw_text", "") or "").strip().lower()
    if filename == "cookies.txt":
        return True
    if filename.endswith(".txt") and caption.startswith("/cookie"):
        return True
    return False


def is_supported_tg_media(message: Any) -> bool:
    """Check whether a Telegram message contains supported photo/video/GIF media."""
    if getattr(message, "photo", None):
        return True
    if getattr(message, "video", None) or getattr(message, "gif", None):
        return True

    doc = getattr(message, "document", None)
    if not doc:
        return False

    attrs = getattr(doc, "attributes", None) or []
    # Exclude stickers
    if any(isinstance(a, DocumentAttributeSticker) for a in attrs):
        return False

    mime = (getattr(doc, "mime_type", "") or "").lower()
    if mime.startswith("image/") or mime.startswith("video/"):
        return True

    if any(isinstance(a, (DocumentAttributeVideo, DocumentAttributeAnimated)) for a in attrs):
        return True

    for attr in attrs:
        if isinstance(attr, DocumentAttributeFilename):
            ext = Path(attr.file_name or "").suffix.lower()
            if ext in MEDIA_EXTENSIONS:
                return True

    return False


def get_tg_dedup_key(message: Any) -> str:
    photo = getattr(message, "photo", None)
    if photo is not None and getattr(photo, "id", None) is not None:
        return f"tg:photo:{photo.id}"
    doc = getattr(message, "document", None)
    if doc is not None and getattr(doc, "id", None) is not None:
        return f"tg:doc:{doc.id}"
    return f"tg:msg:{getattr(message, 'chat_id', 0)}:{getattr(message, 'id', 0)}"


def get_tg_media_extension(message: Any) -> str:
    if getattr(message, "photo", None):
        return ".jpg"

    doc = getattr(message, "document", None)
    if doc is not None:
        for attr in getattr(doc, "attributes", None) or []:
            if isinstance(attr, DocumentAttributeFilename) and attr.file_name:
                ext = Path(attr.file_name).suffix.lower()
                if ext in MEDIA_EXTENSIONS:
                    return ext

        mime = (getattr(doc, "mime_type", "") or "").lower()
        if mime in MIME_TO_EXT:
            return MIME_TO_EXT[mime]

    if getattr(message, "video", None) or getattr(message, "gif", None):
        return ".mp4"
    return ".mp4"


def get_tg_original_filename_stem(message: Any) -> str:
    """Return sanitized original filename stem from DocumentAttributeFilename, or '' if none."""
    doc = getattr(message, "document", None)
    if doc is None:
        return ""
    for attr in getattr(doc, "attributes", None) or []:
        if isinstance(attr, DocumentAttributeFilename) and attr.file_name:
            raw_stem = Path(attr.file_name).stem
            cleaned = sanitize_caption_filename(raw_stem, max_len=80)
            if cleaned:
                return cleaned
    return ""


def get_tg_media_size(message: Any) -> int:
    doc = getattr(message, "document", None)
    if doc is not None and getattr(doc, "size", None):
        return int(doc.size)
    photo = getattr(message, "photo", None)
    if photo is not None and getattr(photo, "sizes", None):
        sizes = [getattr(s, "size", 0) for s in photo.sizes if getattr(s, "size", None)]
        if sizes:
            return int(max(sizes))
    return 0


async def extract_tg_source_label(client: TelegramClient, message: Any) -> str:
    fwd = getattr(message, "fwd_from", None)
    if fwd is not None:
        if getattr(fwd, "from_name", None):
            return sanitize_filename(fwd.from_name, max_len=28, fallback="tg")
        from_id = getattr(fwd, "from_id", None)
        if from_id is not None:
            try:
                entity = await client.get_entity(from_id)
                label = (
                    getattr(entity, "title", None)
                    or getattr(entity, "username", None)
                    or getattr(entity, "first_name", None)
                    or "tg"
                )
                return sanitize_filename(label, max_len=28, fallback="tg")
            except Exception:
                pass
    try:
        sender = await message.get_sender()
        if sender is not None:
            label = (
                getattr(sender, "username", None)
                or getattr(sender, "first_name", None)
                or "tg"
            )
            return sanitize_filename(label, max_len=28, fallback="tg")
    except Exception:
        pass
    return "tg"


class TelegramDownloader:
    def __init__(self, settings: Settings, db: Database, client: TelegramClient) -> None:
        self.settings = settings
        self.db = db
        self.client = client

    async def execute(
        self,
        task: DownloadTask,
        cancel_event: asyncio.Event,
        notifier: ProgressNotifier,
    ) -> None:
        if task.tg_chat_id is None or not task.tg_message_ids:
            raise RuntimeError("缺少原始 Telegram 消息信息，无法下载")

        raw_msgs = await self.client.get_messages(task.tg_chat_id, ids=task.tg_message_ids)
        if not isinstance(raw_msgs, list):
            raw_msgs = [raw_msgs] if raw_msgs else []

        messages = [m for m in raw_msgs if m is not None and is_supported_tg_media(m)]
        if not messages:
            raise RuntimeError("原始 Telegram 消息已被删除或不包含可下载的媒体")

        task.total_items = len(messages)
        task.completed_items = 0
        await notifier(task, True)

        source_label = task.source_label or await extract_tg_source_label(
            self.client, messages[0]
        )
        task.source_label = source_label

        # Determine shared caption for the message / album and auto-translate foreign captions to Chinese once
        album_caption = next(
            ((getattr(m, "raw_text", "") or "").strip() for m in messages if (getattr(m, "raw_text", "") or "").strip()),
            (task.caption or "").strip(),
        )
        if album_caption and not task.caption:
            task.caption = album_caption[:500]
        album_caption_stem = await build_translated_caption_stem(
            album_caption,
            proxy_url=self.settings.proxy_url,
            max_len=60,
        )
        if album_caption_stem:
            if len(messages) > 1:
                task.title = f"{album_caption_stem[:32]} ({len(messages)}项)"
            else:
                task.title = album_caption_stem[:40]
            await notifier(task, False)

        now = datetime.now()
        target_dir = build_monthly_dir(self.settings.download_dir, "telegram", now)
        ts_prefix = now.strftime("%Y%m%d_%H%M%S")

        saved_files: List[str] = []
        newly_downloaded = 0
        total_saved_bytes = 0

        for idx, msg in enumerate(messages, start=1):
            if cancel_event.is_set():
                raise TaskCancelledError("任务已取消")

            item_dedup_key = get_tg_dedup_key(msg)
            existing = await self.db.find_existing_files(
                item_dedup_key, self.settings.download_dir
            )
            if existing:
                saved_files.extend(existing)
                for rel in existing:
                    p = self.settings.download_dir / rel
                    if p.is_file():
                        total_saved_bytes += p.stat().st_size
                task.completed_items = idx
                await notifier(task, False)
                continue

            rel_path, size_bytes = await self._download_single_message(
                task=task,
                msg=msg,
                idx=idx,
                total_items=len(messages),
                source_label=source_label,
                album_caption=album_caption,
                album_caption_stem=album_caption_stem,
                target_dir=target_dir,
                ts_prefix=ts_prefix,
                cancel_event=cancel_event,
                notifier=notifier,
            )
            saved_files.append(rel_path)
            newly_downloaded += 1
            total_saved_bytes += size_bytes

            await self.db.record_dedup(
                dedup_key=item_dedup_key,
                source=TaskSource.TELEGRAM,
                task_id=task.id,
                title=task.title,
                saved_files=[rel_path],
            )
            task.completed_items = idx
            task.saved_files = list(saved_files)
            await notifier(task, False)

        task.saved_files = saved_files
        task.downloaded_bytes = total_saved_bytes
        task.total_bytes = total_saved_bytes

        if newly_downloaded == 0 and saved_files:
            task.status = TaskStatus.SKIPPED
            return

        if task.dedup_key and saved_files:
            await self.db.record_dedup(
                dedup_key=task.dedup_key,
                source=TaskSource.TELEGRAM,
                task_id=task.id,
                title=task.title,
                saved_files=saved_files,
            )

    async def _download_single_message(
        self,
        task: DownloadTask,
        msg: Any,
        idx: int,
        total_items: int,
        source_label: str,
        album_caption: str,
        album_caption_stem: str,
        target_dir: Path,
        ts_prefix: str,
        cancel_event: asyncio.Event,
        notifier: ProgressNotifier,
    ) -> Tuple[str, int]:
        ext = get_tg_media_extension(msg)
        media_id = get_tg_dedup_key(msg).split(":")[-1]
        suffix = f"_{idx}" if total_items > 1 else ""

        # Naming priority:
        # 1) Caption (translated to Chinese if foreign)
        # 2) Original Telegram document filename (when no caption)
        # 3) Timestamp + source + media_id fallback (e.g. captionless photo/video without filename)
        msg_caption = (getattr(msg, "raw_text", "") or "").strip()
        if msg_caption and msg_caption != album_caption:
            item_caption_stem = await build_translated_caption_stem(
                msg_caption,
                proxy_url=self.settings.proxy_url,
                max_len=60,
            )
        else:
            item_caption_stem = album_caption_stem

        if item_caption_stem:
            stem = f"{item_caption_stem}{suffix}"
        else:
            orig_stem = get_tg_original_filename_stem(msg)
            if orig_stem:
                stem = orig_stem
            else:
                stem = f"{ts_prefix}_{source_label}_{media_id}{suffix}"

        self.settings.temp_dir.mkdir(parents=True, exist_ok=True)
        doc_obj = getattr(msg, "document", None)
        if doc_obj is not None and getattr(doc_obj, "id", None) is not None:
            # Deterministic temp path per document enables automatic resume on retry/restart
            temp_path = self.settings.temp_dir / f"tg_doc_{doc_obj.id}.part"
        else:
            temp_path = self.settings.temp_dir / f"tg_{task.id}_{idx}.part"

        expected_size = get_tg_media_size(msg)
        task.downloaded_bytes = 0
        task.total_bytes = expected_size
        task.speed_bps = 0.0
        task.last_progress_mono = time.monotonic()

        loop = asyncio.get_running_loop()
        last_sample_time = time.monotonic()
        last_sample_bytes = 0
        last_notify_time = 0.0
        initialized_sample = False

        def progress_callback(received: int, total: int) -> None:
            nonlocal last_sample_time, last_sample_bytes, last_notify_time, initialized_sample
            if cancel_event.is_set():
                raise TaskCancelledError("用户取消了 Telegram 下载")

            now_t = time.monotonic()
            task.last_progress_mono = now_t

            # First callback after checkpoint resume: baseline last_sample_bytes without spiking speed
            if not initialized_sample:
                initialized_sample = True
                last_sample_time = now_t
                last_sample_bytes = received
            else:
                dt = now_t - last_sample_time
                if dt >= 0.4:
                    delta = max(0, received - last_sample_bytes)
                    instant = delta / dt
                    task.speed_bps = (
                        instant if task.speed_bps <= 0 else (instant * 0.65 + task.speed_bps * 0.35)
                    )
                    last_sample_time = now_t
                    last_sample_bytes = received

            task.downloaded_bytes = received
            if total > 0:
                task.total_bytes = total

            if now_t - last_notify_time >= 0.8:
                last_notify_time = now_t
                loop.create_task(notifier(task, False))

        explicit_cancel = False
        completed_ok = False
        try:
            used_fast = False
            if doc_obj is not None and self.settings.tg_download_workers > 1:
                try:
                    used_fast = await fast_download_document(
                        self.client,
                        msg,
                        temp_path,
                        max_workers=self.settings.tg_download_workers,
                        cancel_event=cancel_event,
                        progress_callback=progress_callback,
                    )
                except TaskCancelledError:
                    explicit_cancel = True
                    raise
                except Exception as exc:
                    if task.downloaded_bytes > 0:
                        # Keep resume checkpoint and surface clear retryable error
                        raise
                    logger.warning("并行分片下载初始化失败 (%s)，自动回退标准下载", exc)
                    used_fast = False

            if used_fast:
                actual_temp = temp_path
            else:
                cleanup_checkpoint_files(temp_path)
                task.downloaded_bytes = 0
                initialized_sample = False
                last_sample_time = time.monotonic()
                last_sample_bytes = 0
                downloaded = await self.client.download_media(
                    msg,
                    file=str(temp_path),
                    progress_callback=progress_callback,
                )
                if cancel_event.is_set():
                    explicit_cancel = True
                    raise TaskCancelledError("用户取消了 Telegram 下载")

                if not downloaded:
                    raise RuntimeError("Telegram 返回空文件，下载失败")
                actual_temp = Path(downloaded)

            if cancel_event.is_set():
                explicit_cancel = True
                raise TaskCancelledError("用户取消了 Telegram 下载")

            if not actual_temp.is_file():
                raise RuntimeError("下载完成后未找到临时文件")

            final_path = make_unique_path(target_dir, stem, ext)
            atomic_move_file(actual_temp, final_path)
            completed_ok = True
            size_bytes = final_path.stat().st_size
            rel_path = final_path.relative_to(self.settings.download_dir).as_posix()
            return rel_path, size_bytes

        except (TaskCancelledError, asyncio.CancelledError):
            # Preserve resumable checkpoint on server shutdown; delete on explicit user cancel
            if task.error_message != "服务重启导致任务中断，可点击重试":
                explicit_cancel = True
            raise
        finally:
            if completed_ok or explicit_cancel:
                cleanup_checkpoint_files(temp_path)
