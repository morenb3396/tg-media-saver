from __future__ import annotations

import asyncio
import html
import logging
import time
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
from telethon import Button, TelegramClient, events
from telethon.errors import FloodWaitError, MessageNotModifiedError

from app.config import Settings
from app.database import Database
from app.fast_telethon import sender_pool
from app.models import DownloadTask, TaskSource, TaskStatus
from app.task_manager import TaskManager
from app.tg_downloader import (
    TelegramDownloader,
    extract_tg_source_label,
    get_tg_dedup_key,
    is_cookie_upload,
    is_supported_tg_media,
)
from app.utils import (
    extract_candidate_urls,
    format_bytes,
    format_speed,
    get_disk_usage_info,
    inspect_cookies_file,
    render_progress_bar,
    resolve_tco_url,
    sanitize_filename,
)

logger = logging.getLogger(__name__)


class BotService:
    def __init__(
        self,
        settings: Settings,
        db: Database,
        task_manager: TaskManager,
    ) -> None:
        self.settings = settings
        self.db = db
        self.task_manager = task_manager

        self.client = TelegramClient(
            str(settings.session_path),
            settings.tg_api_id,
            settings.tg_api_hash,
            proxy=settings.get_telethon_proxy(),
        )
        self.tg_downloader = TelegramDownloader(settings, db, self.client)
        self.task_manager.register_executor(
            TaskSource.TELEGRAM, self.tg_downloader.execute
        )
        self.task_manager.add_status_listener(self.on_task_update)

        self.bot_username: str = ""
        self.bot_id: Optional[int] = None
        self.connected: bool = False

        # Album debouncing buffers: (chat_id, grouped_id) -> list of messages
        self._album_messages: Dict[Tuple[int, int], List[Any]] = {}
        self._album_timers: Dict[Tuple[int, int], asyncio.Task] = {}

        # Card edit throttling & per-task edit serialization lock
        self._last_edit_ts: Dict[str, float] = {}
        self._last_card_sig: Dict[str, str] = {}
        self._card_locks: Dict[str, asyncio.Lock] = {}
        self._retry_edit_tasks: Dict[str, asyncio.Task] = {}

        self._register_handlers()

    def get_bot_status(self) -> Dict[str, Any]:
        return {
            "connected": self.connected,
            "username": self.bot_username,
            "bot_id": self.bot_id,
            "allowed_users_count": len(self.settings.allowed_user_ids),
        }

    async def start(self) -> None:
        self.settings.validate_bot_credentials()
        await self.client.start(bot_token=self.settings.tg_bot_token)
        me = await self.client.get_me()
        self.bot_username = getattr(me, "username", "") or ""
        self.bot_id = getattr(me, "id", None)
        self.connected = True
        logger.info("Telegram Bot 已连接: @%s (ID=%s)", self.bot_username, self.bot_id)

    async def stop(self) -> None:
        self.task_manager.remove_status_listener(self.on_task_update)
        for timer in list(self._album_timers.values()):
            timer.cancel()
        self._album_timers.clear()
        self._album_messages.clear()
        for rt in list(self._retry_edit_tasks.values()):
            rt.cancel()
        self._retry_edit_tasks.clear()
        self.connected = False
        await sender_pool.clear_client(self.client)
        if self.client.is_connected():
            await self.client.disconnect()
        logger.info("Telegram Bot 已断开连接")

    def _is_allowed(self, sender_id: Optional[int], is_private: bool) -> bool:
        if not is_private:
            return False
        if sender_id is None:
            return False
        return int(sender_id) in self.settings.allowed_user_ids

    def _register_handlers(self) -> None:
        @self.client.on(events.NewMessage(incoming=True))
        async def handle_new_message(event: events.NewMessage.Event) -> None:
            if not self._is_allowed(event.sender_id, event.is_private):
                return

            msg = event.message
            text = (msg.raw_text or "").strip()

            # Commands
            if text.startswith("/"):
                cmd = text.split()[0].split("@")[0].lower()
                if cmd in {"/start", "/help"}:
                    await self._cmd_help(event)
                    return
                if cmd == "/status":
                    await self._cmd_status(event)
                    return
                if cmd == "/recent":
                    await self._cmd_recent(event)
                    return
                if cmd == "/cookie":
                    if is_cookie_upload(msg):
                        await self._handle_cookie_upload(event)
                    else:
                        await self._cmd_cookie(event)
                    return

            # Cookie file upload
            if is_cookie_upload(msg):
                await self._handle_cookie_upload(event)
                return

            # Album (Media Group) debouncing
            if msg.grouped_id is not None:
                self._buffer_album_message(event.chat_id, msg.grouped_id, msg)
                return

            # Single media message
            if is_supported_tg_media(msg):
                await self._enqueue_tg_messages(event.chat_id, [msg])

            # Extract any Twitter/X links from text or caption
            if text:
                await self._enqueue_twitter_from_text(
                    chat_id=event.chat_id,
                    reply_to_msg_id=msg.id,
                    text=text,
                )

        @self.client.on(events.CallbackQuery())
        async def handle_callback(event: events.CallbackQuery.Event) -> None:
            if event.sender_id is None or int(event.sender_id) not in self.settings.allowed_user_ids:
                await event.answer("无权限操作", alert=True)
                return

            data = (event.data or b"").decode("utf-8", errors="ignore")
            if ":" not in data:
                await event.answer()
                return

            action, task_id = data.split(":", 1)
            if action == "cancel":
                ok = await self.task_manager.cancel(task_id)
                if ok:
                    await event.answer("任务已停止")
                else:
                    # Sync stale card if the task already ended/restarted
                    stored = await self.db.get_task(task_id)
                    if stored:
                        await self.on_task_update(stored, force=True)
                    await event.answer("任务已停止，已刷新卡片状态")
            elif action == "retry":
                task = await self.task_manager.retry(task_id)
                if task:
                    await event.answer("已重新加入下载队列")
                else:
                    await event.answer("未找到历史任务记录", alert=True)
            else:
                await event.answer()

    def _buffer_album_message(self, chat_id: int, grouped_id: int, msg: Any) -> None:
        key = (chat_id, grouped_id)
        self._album_messages.setdefault(key, []).append(msg)

        old_timer = self._album_timers.get(key)
        if old_timer and not old_timer.done():
            old_timer.cancel()

        async def _flush() -> None:
            try:
                await asyncio.sleep(self.settings.album_debounce_seconds)
            except asyncio.CancelledError:
                return
            msgs = self._album_messages.pop(key, [])
            self._album_timers.pop(key, None)
            if not msgs:
                return
            msgs.sort(key=lambda m: m.id)

            media_msgs = [m for m in msgs if is_supported_tg_media(m)]
            if media_msgs:
                await self._enqueue_tg_messages(
                    chat_id=chat_id,
                    messages=media_msgs,
                    grouped_id=grouped_id,
                )

            combined_text = "\n".join(
                (m.raw_text or "").strip() for m in msgs if (m.raw_text or "").strip()
            )
            if combined_text:
                await self._enqueue_twitter_from_text(
                    chat_id=chat_id,
                    reply_to_msg_id=msgs[0].id,
                    text=combined_text,
                )

        self._album_timers[key] = asyncio.create_task(_flush())

    async def _enqueue_tg_messages(
        self,
        chat_id: int,
        messages: List[Any],
        grouped_id: Optional[int] = None,
    ) -> None:
        first = messages[0]
        source_label = await extract_tg_source_label(self.client, first)
        caption = next(
            ((m.raw_text or "").strip() for m in messages if (m.raw_text or "").strip()),
            "",
        )

        if len(messages) > 1:
            title = f"{source_label} 相册 ({len(messages)}项)"
            dedup_key = f"tg:group:{grouped_id}" if grouped_id else get_tg_dedup_key(first)
        else:
            media_kind = (
                "视频"
                if (getattr(first, "video", None) or getattr(first, "gif", None))
                else "图片/媒体"
            )
            title = f"{source_label} {media_kind}"
            dedup_key = get_tg_dedup_key(first)

        existing_active = self.task_manager.find_active_by_dedup_key(dedup_key)
        if existing_active is not None:
            await self.client.send_message(
                chat_id,
                f"⏳ 该媒体已在下载队列中（任务 <code>{existing_active.id}</code>），已自动去重避免重复下载。",
                reply_to=first.id,
                parse_mode="html",
            )
            return

        task = DownloadTask(
            id=self.task_manager.new_task_id(),
            source=TaskSource.TELEGRAM,
            status=TaskStatus.QUEUED,
            title=title,
            source_label=source_label,
            dedup_key=dedup_key,
            caption=caption[:500],
            tg_chat_id=chat_id,
            tg_message_ids=[m.id for m in messages],
            total_items=len(messages),
        )

        card_msg = await self.client.send_message(
            chat_id,
            self._render_card(task),
            reply_to=first.id,
            parse_mode="html",
            buttons=self._build_buttons(task),
        )
        task.status_message_id = card_msg.id
        self._last_edit_ts[task.id] = time.monotonic()
        self._last_card_sig[task.id] = self._card_signature(task)

        await self.task_manager.submit(task)

    async def _enqueue_twitter_from_text(
        self, chat_id: int, reply_to_msg_id: int, text: str
    ) -> None:
        direct_tweets, short_urls = extract_candidate_urls(text)
        tweets = list(direct_tweets)
        seen_ids = {tid for _, tid, _ in tweets}

        if short_urls:
            async with aiohttp.ClientSession() as session:
                for short in short_urls:
                    resolved = await resolve_tco_url(
                        short, session=session, proxy_url=self.settings.proxy_url
                    )
                    if resolved and resolved[1] not in seen_ids:
                        seen_ids.add(resolved[1])
                        tweets.append(resolved)

        for canonical_url, tweet_id, author_hint in tweets:
            tw_dedup = f"tw:{tweet_id}"
            existing_active = self.task_manager.find_active_by_dedup_key(tw_dedup)
            if existing_active is not None:
                await self.client.send_message(
                    chat_id,
                    f"⏳ 该推文已在下载队列中（任务 <code>{existing_active.id}</code>），已自动去重。",
                    reply_to=reply_to_msg_id,
                    parse_mode="html",
                )
                continue

            author_label = sanitize_filename(
                author_hint if author_hint != "i" else "twitter",
                max_len=28,
                fallback="twitter",
            )
            title = (
                f"@{author_label} 推文 ({tweet_id})"
                if author_hint != "i"
                else f"推文 {tweet_id}"
            )
            task = DownloadTask(
                id=self.task_manager.new_task_id(),
                source=TaskSource.TWITTER,
                status=TaskStatus.QUEUED,
                title=title,
                source_label=author_label,
                dedup_key=f"tw:{tweet_id}",
                caption="",
                url=canonical_url,
                tg_chat_id=chat_id,
                tg_message_ids=[reply_to_msg_id],
                total_items=1,
            )

            card_msg = await self.client.send_message(
                chat_id,
                self._render_card(task),
                reply_to=reply_to_msg_id,
                parse_mode="html",
                buttons=self._build_buttons(task),
            )
            task.status_message_id = card_msg.id
            self._last_edit_ts[task.id] = time.monotonic()
            self._last_card_sig[task.id] = self._card_signature(task)

            await self.task_manager.submit(task)

    async def _handle_cookie_upload(self, event: events.NewMessage.Event) -> None:
        self.settings.cookies_file.parent.mkdir(parents=True, exist_ok=True)
        tmp_cookie = self.settings.temp_dir / "cookies_upload.tmp"
        self.settings.temp_dir.mkdir(parents=True, exist_ok=True)
        try:
            await self.client.download_media(event.message, file=str(tmp_cookie))
            content = tmp_cookie.read_text(encoding="utf-8", errors="replace")
            self.settings.cookies_file.write_text(content, encoding="utf-8")
            info = inspect_cookies_file(self.settings.cookies_file)
            status_text = (
                "✅ <b>Twitter Cookie 已更新并立即生效</b>\n"
                f"• 有效条目：<code>{info['line_count']}</code> 条\n"
                f"• auth_token：{'✅' if info['has_auth_token'] else '⚠️ 未检测到'}\n"
                f"• ct0：{'✅' if info['has_ct0'] else '⚠️ 未检测到'}"
            )
            await event.reply(status_text, parse_mode="html")
            logger.info("通过 Telegram 更新了 Twitter cookies.txt (%s 条)", info["line_count"])
        except Exception as exc:
            await event.reply(f"❌ 更新 Cookie 失败：{html.escape(str(exc))}", parse_mode="html")
        finally:
            if tmp_cookie.exists():
                try:
                    tmp_cookie.unlink()
                except OSError:
                    pass

    async def _cmd_help(self, event: events.NewMessage.Event) -> None:
        msg = (
            "📦 <b>NAS 媒体自动下载机器人</b>\n\n"
            "<b>直接发送或转发以下内容即可自动保存到 NAS：</b>\n"
            "• Telegram 视频、图片、GIF、相册、原图/视频文件（支持最大 2GB）\n"
            "• Twitter/X 推文链接（自动下载视频、GIF、多图）\n"
            "• 发送 <code>cookies.txt</code> 文件可直接热更新 Twitter Cookie\n\n"
            "<b>常用命令：</b>\n"
            "• /status — 查看实时队列、统计和 NAS 剩余空间\n"
            "• /recent — 查看最近 10 条下载记录\n"
            "• /cookie — 查看 Twitter Cookie 状态\n\n"
            f"🌐 Web 管理面板：<code>http://&lt;NAS_IP&gt;:{self.settings.web_port}</code>"
        )
        await event.reply(msg, parse_mode="html")

    async def _cmd_status(self, event: events.NewMessage.Event) -> None:
        stats = await self.db.get_stats()
        active = self.task_manager.get_active_tasks()
        disk = get_disk_usage_info(self.settings.download_dir)
        cookie = inspect_cookies_file(self.settings.cookies_file)

        active_lines = []
        for t in active[:6]:
            pct = round(t.progress_ratio * 100, 1)
            active_lines.append(
                f"  • [{t.source.value}] {html.escape(t.title)} — {pct}% ({format_speed(t.effective_speed_bps)})"
            )
        active_block = "\n".join(active_lines) if active_lines else "  • 当前无进行中的任务"

        cookie_badge = "✅ 已配置" if cookie["valid"] else "⚪ 未配置（免登录模式）"
        text = (
            "📊 <b>运行状态</b>\n\n"
            f"<b>活跃任务（{len(active)}）</b>\n{active_block}\n\n"
            f"<b>累计统计</b>\n"
            f"• 今日完成：<code>{stats['today_completed']}</code>\n"
            f"• 总计完成：<code>{stats['completed_tasks']}</code>"
            f"（TG {stats['telegram_completed']} / X {stats['twitter_completed']}）\n"
            f"• 智能去重跳过：<code>{stats['skipped_tasks']}</code> | 失败：<code>{stats['failed_tasks']}</code>\n"
            f"• 累计下载量：<code>{format_bytes(stats['total_bytes'])}</code>\n\n"
            f"<b>存储与凭证</b>\n"
            f"• NAS 剩余空间：<code>{disk['free_human']}</code> / {disk['total_human']}\n"
            f"• Twitter Cookie：{cookie_badge}"
        )
        await event.reply(text, parse_mode="html")

    async def _cmd_recent(self, event: events.NewMessage.Event) -> None:
        tasks, total = await self.db.list_tasks(limit=10, offset=0)
        if not tasks:
            await event.reply("暂无下载记录。")
            return

        icons = {
            TaskStatus.QUEUED: "⏳",
            TaskStatus.DOWNLOADING: "⬇️",
            TaskStatus.COMPLETED: "✅",
            TaskStatus.SKIPPED: "♻️",
            TaskStatus.CANCELLED: "🚫",
            TaskStatus.FAILED: "❌",
        }
        lines = [f"🕘 <b>最近下载记录（共 {total} 条）</b>\n"]
        for t in tasks:
            icon = icons.get(t.status, "•")
            size_str = format_bytes(t.downloaded_bytes) if t.downloaded_bytes else "--"
            lines.append(
                f"{icon} <b>{html.escape(t.title or t.id)}</b> ({len(t.saved_files)}文件 / {size_str})\n"
                f"    <code>{t.created_at}</code>"
            )
        await event.reply("\n".join(lines), parse_mode="html")

    async def _cmd_cookie(self, event: events.NewMessage.Event) -> None:
        info = inspect_cookies_file(self.settings.cookies_file)
        if not info["exists"]:
            text = (
                "🍪 <b>Twitter Cookie 状态：未配置</b>\n\n"
                "当前使用免登录模式（公开推文可直接下载）。\n"
                "如需下载 NSFW / 敏感内容或需登录推文，可以直接把浏览器导出的 "
                "<code>cookies.txt</code> 发给我，或在 Web 面板中粘贴保存。"
            )
        else:
            text = (
                f"🍪 <b>Twitter Cookie 状态：{'✅ 可用' if info['valid'] else '⚠️ 可能无效'}</b>\n\n"
                f"• 条目数：<code>{info['line_count']}</code>\n"
                f"• auth_token：{'✅' if info['has_auth_token'] else '❌ 缺失'}\n"
                f"• ct0：{'✅' if info['has_ct0'] else '❌ 缺失'}\n"
                f"• 更新时间：<code>{info['updated_at'] or '--'}</code>\n\n"
                "直接发送新的 <code>cookies.txt</code> 即可覆盖热更新。"
            )
        await event.reply(text, parse_mode="html")

    async def on_task_update(self, task: DownloadTask, force: bool = False) -> None:
        if not self.connected or task.tg_chat_id is None or task.status_message_id is None:
            return

        # Drop stale non-forced progress callbacks once a task has already reached a terminal state
        if not force and task.status.is_terminal:
            return

        lock = self._card_locks.setdefault(task.id, asyncio.Lock())
        async with lock:
            now_t = time.monotonic()
            last_t = self._last_edit_ts.get(task.id, 0.0)
            if not force and not task.status.is_terminal:
                if now_t - last_t < self.settings.progress_update_interval:
                    return

            sig = self._card_signature(task)
            if not force and self._last_card_sig.get(task.id) == sig:
                return

            # Cancel any pending FloodWait retry if a newer terminal update arrived
            pending_rt = self._retry_edit_tasks.pop(task.id, None)
            if pending_rt and not pending_rt.done() and pending_rt is not asyncio.current_task():
                pending_rt.cancel()

            text = self._render_card(task)
            buttons = self._build_buttons(task)
            try:
                await self.client.edit_message(
                    task.tg_chat_id,
                    task.status_message_id,
                    text,
                    parse_mode="html",
                    buttons=buttons,
                )
                self._last_edit_ts[task.id] = now_t
                self._last_card_sig[task.id] = sig
            except MessageNotModifiedError:
                self._last_card_sig[task.id] = sig
            except FloodWaitError as exc:
                wait_s = float(exc.seconds) + 0.8
                self._last_edit_ts[task.id] = now_t + wait_s
                logger.warning("Telegram 编辑频率受限，退避 %.1fs [%s]", wait_s, task.id)
                if task.status.is_terminal or force:
                    self._schedule_retry_edit(task, wait_s)
                    return
            except Exception as exc:
                logger.warning("更新状态卡片失败 [%s]: %s", task.id, exc)
            finally:
                if task.status.is_terminal and task.id not in self._retry_edit_tasks:
                    self._last_edit_ts.pop(task.id, None)
                    self._last_card_sig.pop(task.id, None)
                    self._card_locks.pop(task.id, None)

    def _schedule_retry_edit(self, task: DownloadTask, delay: float) -> None:
        async def _delayed() -> None:
            try:
                await asyncio.sleep(delay)
                latest = await self.db.get_task(task.id) or task
                await self.on_task_update(latest, force=True)
            except asyncio.CancelledError:
                return
            except Exception as exc:
                logger.warning("延迟重试更新卡片失败 [%s]: %s", task.id, exc)
            finally:
                self._retry_edit_tasks.pop(task.id, None)

        self._retry_edit_tasks[task.id] = asyncio.create_task(_delayed())

    @staticmethod
    def _build_buttons(task: DownloadTask) -> Optional[List[List[Any]]]:
        if task.status in {TaskStatus.QUEUED, TaskStatus.DOWNLOADING}:
            return [[Button.inline("❌ 取消任务", data=f"cancel:{task.id}".encode())]]
        if task.status in {TaskStatus.FAILED, TaskStatus.CANCELLED}:
            return [[Button.inline("🔄 重新下载", data=f"retry:{task.id}".encode())]]
        return None

    @staticmethod
    def _card_signature(task: DownloadTask) -> str:
        pct = int(round(task.progress_ratio * 100))
        return f"{task.status.value}|{task.completed_items}/{task.total_items}|{pct}|{len(task.saved_files)}|{task.error_message}"

    @staticmethod
    def _render_card(task: DownloadTask) -> str:
        source_badge = "Telegram" if task.source == TaskSource.TELEGRAM else "Twitter/X"
        title = html.escape(task.title or task.id)

        status_map = {
            TaskStatus.QUEUED: "⏳ 排队等待中",
            TaskStatus.DOWNLOADING: "⬇️ 正在下载到 NAS",
            TaskStatus.COMPLETED: "✅ 已保存到 NAS",
            TaskStatus.SKIPPED: "♻️ 已存在（智能去重跳过）",
            TaskStatus.CANCELLED: "🚫 已取消",
            TaskStatus.FAILED: "❌ 下载失败",
        }
        header = f"<b>{status_map.get(task.status, task.status.value)}</b>"
        lines = [header, f"来源：<code>{source_badge}</code> | {title}"]

        if task.status == TaskStatus.QUEUED:
            lines.append(f"任务 ID：<code>{task.id}</code>")
            if task.total_items > 1:
                lines.append(f"媒体数量：<code>{task.total_items}</code> 项")

        elif task.status == TaskStatus.DOWNLOADING:
            ratio = task.progress_ratio
            bar = render_progress_bar(ratio, width=12)
            pct = ratio * 100.0
            lines.append(f"<code>[{bar}] {pct:5.1f}%</code>")
            if task.total_items > 1:
                lines.append(
                    f"条目进度：<code>{task.completed_items}/{task.total_items}</code>"
                )
            if task.total_bytes > 0:
                lines.append(
                    f"传输：<code>{format_bytes(task.downloaded_bytes)} / {format_bytes(task.total_bytes)}</code>"
                    f" | 速度：<code>{format_speed(task.effective_speed_bps)}</code>"
                )
            elif task.downloaded_bytes > 0:
                lines.append(
                    f"已接收：<code>{format_bytes(task.downloaded_bytes)}</code>"
                    f" | 速度：<code>{format_speed(task.effective_speed_bps)}</code>"
                )

        elif task.status in {TaskStatus.COMPLETED, TaskStatus.SKIPPED}:
            size_str = format_bytes(task.downloaded_bytes) if task.downloaded_bytes > 0 else "--"
            lines.append(f"文件数：<code>{len(task.saved_files)}</code> | 大小：<code>{size_str}</code>")
            if task.saved_files:
                preview = task.saved_files[:5]
                for rel in preview:
                    lines.append(f"📁 <code>{html.escape(rel)}</code>")
                if len(task.saved_files) > 5:
                    lines.append(f"<i>... 其余 {len(task.saved_files) - 5} 个文件已保存</i>")

        elif task.status == TaskStatus.CANCELLED:
            lines.append(f"任务 ID：<code>{task.id}</code>")
            if task.error_message:
                lines.append(f"说明：{html.escape(task.error_message)}")

        elif task.status == TaskStatus.FAILED:
            lines.append(f"任务 ID：<code>{task.id}</code>")
            err = html.escape((task.error_message or "未知错误")[:300])
            lines.append(f"原因：<code>{err}</code>")

        return "\n".join(lines)


class BotController:
    """Manages BotService lifecycle and supports live reconnect after Web settings updates."""

    def __init__(
        self,
        settings: Settings,
        db: Database,
        task_manager: TaskManager,
    ) -> None:
        self.settings = settings
        self.db = db
        self.task_manager = task_manager
        self._lock = asyncio.Lock()
        self._bot: Optional[BotService] = None
        self._run_task: Optional[asyncio.Task] = None
        self._last_error: str = ""
        self._stopping: bool = False

    def get_status(self) -> Dict[str, Any]:
        if self._bot is not None and self._bot.connected:
            status = self._bot.get_bot_status()
            status["error"] = ""
            return status
        return {
            "connected": False,
            "username": self._bot.bot_username if self._bot else "",
            "bot_id": self._bot.bot_id if self._bot else None,
            "allowed_users_count": len(self.settings.allowed_user_ids),
            "error": self._last_error,
        }

    async def reconnect(self) -> Dict[str, Any]:
        async with self._lock:
            await self._stop_unlocked()
            self._last_error = ""

            try:
                self.settings.validate_bot_credentials()
            except ValueError as exc:
                self._last_error = str(exc)
                logger.warning("Telegram Bot 未连接: %s", self._last_error)
                return self.get_status()

            bot = BotService(self.settings, self.db, self.task_manager)
            try:
                await asyncio.wait_for(bot.start(), timeout=25.0)
                self._bot = bot
                self._run_task = asyncio.create_task(
                    self._monitor_bot(bot), name="tg-bot-runner"
                )
            except asyncio.TimeoutError:
                self._last_error = "连接 Telegram 超时，请检查网络或代理设置"
                logger.error(self._last_error)
                await bot.stop()
            except Exception as exc:
                self._last_error = f"连接失败: {exc}"
                logger.error("Telegram Bot 连接失败: %s", exc)
                await bot.stop()

            return self.get_status()

    async def _monitor_bot(self, bot: BotService) -> None:
        try:
            await bot.client.run_until_disconnected()
        except asyncio.CancelledError:
            return
        except Exception as exc:
            self._last_error = f"连接中断: {exc}"
            bot.connected = False
            logger.error("Telegram Bot 运行异常断开: %s", exc)

        if self._stopping or self._bot is not bot:
            return

        bot.connected = False
        delay = 5.0
        while not self._stopping and self._bot is bot:
            logger.info("Telegram Bot 将在 %.0fs 后尝试自动重连...", delay)
            try:
                await asyncio.sleep(delay)
            except asyncio.CancelledError:
                return
            if self._stopping or self._bot is not bot:
                return
            status = await self.reconnect()
            if status.get("connected"):
                return
            delay = min(30.0, delay * 2)

    async def _stop_unlocked(self) -> None:
        if (
            self._run_task is not None
            and not self._run_task.done()
            and self._run_task is not asyncio.current_task()
        ):
            self._run_task.cancel()
            await asyncio.gather(self._run_task, return_exceptions=True)
        self._run_task = None

        if self._bot is not None:
            try:
                await self._bot.stop()
            except Exception as exc:
                logger.debug("停止旧 Bot 实例时出错: %s", exc)
            self._bot = None

    async def sync_tasks(self, tasks: List[DownloadTask]) -> None:
        """Force-sync Telegram status cards for tasks (e.g., interrupted across restarts)."""
        if self._bot is None or not self._bot.connected:
            return
        for task in tasks:
            try:
                await self._bot.on_task_update(task, force=True)
            except Exception as exc:
                logger.warning("启动同步卡片状态失败 [%s]: %s", task.id, exc)

    async def stop(self) -> None:
        self._stopping = True
        async with self._lock:
            await self._stop_unlocked()

