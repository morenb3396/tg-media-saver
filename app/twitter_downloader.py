from __future__ import annotations

import asyncio
import json
import logging
import re
import shutil
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

import aiohttp

from app.config import Settings
from app.database import Database
from app.models import DownloadTask, TaskSource, TaskStatus
from app.task_manager import ProgressNotifier, TaskCancelledError
from app.translator import build_translated_caption_stem
from app.utils import (
    MEDIA_EXTENSIONS,
    MIME_TO_EXT,
    atomic_move_file,
    build_monthly_dir,
    inspect_cookies_file,
    make_unique_path,
    parse_twitter_url,
    sanitize_filename,
)

logger = logging.getLogger(__name__)

YTDLP_PROGRESS_RE = re.compile(
    r"\[download\]\s+(?P<pct>\d+(?:\.\d+)?)%\s+of\s+~?\s*(?P<total>[\d.]+)(?P<unit>[KMGTP]?i?B)(?:\s+at\s+(?P<speed>[\d.]+)(?P<sunit>[KMGTP]?i?B)/s)?",
    re.IGNORECASE,
)

UNIT_MULTIPLIERS = {
    "b": 1,
    "kb": 1000,
    "kib": 1024,
    "mb": 1000**2,
    "mib": 1024**2,
    "gb": 1000**3,
    "gib": 1024**3,
    "tb": 1000**4,
    "tib": 1024**4,
}


def _find_binary(name: str) -> Optional[str]:
    found = shutil.which(name)
    if found:
        return found
    bin_dir = Path(sys.executable).resolve().parent
    for suffix in ("", ".exe"):
        candidate = bin_dir / f"{name}{suffix}"
        if candidate.is_file():
            return str(candidate)
    return None


def _to_bytes(value: str, unit: str) -> int:
    try:
        num = float(value)
        mult = UNIT_MULTIPLIERS.get(unit.lower(), 1)
        return int(num * mult)
    except ValueError:
        return 0


def _pick_fxtwitter_media(tweet: Dict[str, Any]) -> List[Dict[str, str]]:
    """Extract ordered direct media descriptors (url, ext, kind) from FxTwitter JSON."""
    media = tweet.get("media") or {}
    raw_items: List[Dict[str, Any]] = []

    if isinstance(media.get("all"), list) and media["all"]:
        raw_items = media["all"]
    else:
        for key in ("videos", "photos"):
            items = media.get(key)
            if isinstance(items, list):
                raw_items.extend(items)

    results: List[Dict[str, str]] = []
    seen_urls = set()

    for item in raw_items:
        if not isinstance(item, dict):
            continue
        kind = (item.get("type") or "").lower()
        url = ""
        ext = ""

        if kind in {"video", "gif"}:
            variants = item.get("variants") or []
            mp4_variants = [
                v
                for v in variants
                if isinstance(v, dict)
                and (v.get("content_type") or "").lower() == "video/mp4"
                and v.get("url")
            ]
            if mp4_variants:
                mp4_variants.sort(key=lambda v: int(v.get("bitrate") or 0), reverse=True)
                url = str(mp4_variants[0]["url"])
                ext = ".mp4"
            elif item.get("url"):
                url = str(item["url"])
                ext = ".mp4"
        else:
            raw_url = str(item.get("url") or "")
            if raw_url:
                # Request original quality from pbs.twimg.com if applicable
                if "pbs.twimg.com/media/" in raw_url and "name=" not in raw_url:
                    sep = "&" if "?" in raw_url else "?"
                    url = f"{raw_url}{sep}name=orig"
                else:
                    url = raw_url
                path_ext = Path(urlparse(raw_url).path).suffix.lower()
                ext = path_ext if path_ext in MEDIA_EXTENSIONS else ".jpg"

        if url and url not in seen_urls:
            seen_urls.add(url)
            results.append({"url": url, "ext": ext or ".bin", "kind": kind or "media"})

    return results


class TwitterDownloader:
    """
    3-tier resilient Twitter/X media downloader (Videos + GIFs + Multi-Photos):
      1. FxTwitter API -> direct async streaming (fast, byte progress, works great for public tweets)
      2. gallery-dl (with optional cookies.txt) -> handles NSFW / login-gated photos + videos + GIFs
      3. yt-dlp (with optional cookies.txt) -> fallback for HLS / complex video streams
    """

    def __init__(self, settings: Settings, db: Database) -> None:
        self.settings = settings
        self.db = db

    def _has_cookies(self) -> bool:
        return self.settings.cookies_file.is_file() and self.settings.cookies_file.stat().st_size > 0

    async def execute(
        self,
        task: DownloadTask,
        cancel_event: asyncio.Event,
        notifier: ProgressNotifier,
    ) -> None:
        parsed = parse_twitter_url(task.url)
        if not parsed:
            raise RuntimeError("无效的 Twitter/X 推文链接")

        canonical_url, tweet_id, author_hint = parsed
        task.url = canonical_url
        task.dedup_key = f"tw:{tweet_id}"

        # Smart deduplication
        existing = await self.db.find_existing_files(
            task.dedup_key, self.settings.download_dir
        )
        if existing:
            total_size = 0
            for rel in existing:
                p = self.settings.download_dir / rel
                if p.is_file():
                    total_size += p.stat().st_size
            task.saved_files = existing
            task.total_items = len(existing)
            task.completed_items = len(existing)
            task.downloaded_bytes = total_size
            task.total_bytes = total_size
            task.status = TaskStatus.SKIPPED
            return

        staging_dir = self.settings.temp_dir / f"tw_{task.id}"
        staging_dir.mkdir(parents=True, exist_ok=True)

        author_name = sanitize_filename(
            author_hint if author_hint != "i" else "twitter", max_len=28, fallback="twitter"
        )
        downloaded_staging_files: List[Path] = []
        tier_errors: List[str] = []

        try:
            # Tier 1: FxTwitter API (fast path for public tweets)
            try:
                fx_files, fx_author, fx_text = await self._try_fxtwitter(
                    task=task,
                    tweet_id=tweet_id,
                    staging_dir=staging_dir,
                    cancel_event=cancel_event,
                    notifier=notifier,
                )
                if fx_author:
                    author_name = sanitize_filename(fx_author, max_len=28, fallback=author_name)
                    task.source_label = author_name
                    task.title = f"@{author_name} 推文 ({tweet_id})"
                if fx_text and not task.caption:
                    task.caption = fx_text[:500]
                if fx_files:
                    downloaded_staging_files = fx_files
            except TaskCancelledError:
                raise
            except Exception as exc:
                logger.info("FxTwitter 提取未命中 [%s]: %s，切换备选引擎", tweet_id, exc)
                tier_errors.append(f"FxTwitter: {exc}")

            # Tier 2: gallery-dl (full media: photos + videos + GIFs + cookies)
            if not downloaded_staging_files:
                if cancel_event.is_set():
                    raise TaskCancelledError("任务已取消")
                self._clear_dir(staging_dir)
                try:
                    gdl_files = await self._try_gallery_dl(
                        task=task,
                        url=canonical_url,
                        staging_dir=staging_dir,
                        cancel_event=cancel_event,
                        notifier=notifier,
                    )
                    if gdl_files:
                        downloaded_staging_files = gdl_files
                        meta_author, meta_text = self._extract_staging_metadata(staging_dir)
                        if meta_author:
                            author_name = sanitize_filename(
                                meta_author, max_len=28, fallback=author_name
                            )
                            task.source_label = author_name
                        if meta_text and not task.caption:
                            task.caption = meta_text[:500]
                except TaskCancelledError:
                    raise
                except Exception as exc:
                    logger.info("gallery-dl 提取未命中 [%s]: %s，尝试 yt-dlp", tweet_id, exc)
                    tier_errors.append(f"gallery-dl: {exc}")

            # Tier 3: yt-dlp (video/GIF HLS fallback + cookies)
            if not downloaded_staging_files:
                if cancel_event.is_set():
                    raise TaskCancelledError("任务已取消")
                self._clear_dir(staging_dir)
                try:
                    yt_files = await self._try_ytdlp(
                        task=task,
                        url=canonical_url,
                        staging_dir=staging_dir,
                        cancel_event=cancel_event,
                        notifier=notifier,
                    )
                    if yt_files:
                        downloaded_staging_files = yt_files
                        meta_author, meta_text = self._extract_staging_metadata(staging_dir)
                        if meta_author:
                            author_name = sanitize_filename(
                                meta_author, max_len=28, fallback=author_name
                            )
                            task.source_label = author_name
                        if meta_text and not task.caption:
                            task.caption = meta_text[:500]
                except TaskCancelledError:
                    raise
                except Exception as exc:
                    logger.warning("yt-dlp 提取失败 [%s]: %s", tweet_id, exc)
                    tier_errors.append(f"yt-dlp: {exc}")

            if cancel_event.is_set():
                raise TaskCancelledError("任务已取消")

            if not downloaded_staging_files:
                cookie_info = inspect_cookies_file(self.settings.cookies_file)
                if not cookie_info["valid"]:
                    raise RuntimeError(
                        "未能提取该推文媒体（可能为 NSFW/敏感内容、需登录查看或纯文字推文）。"
                        "请在 Web 面板或直接发送 cookies.txt 配置 Twitter Cookie 后点击重试。"
                    )
                detail = " | ".join(tier_errors[-2:]) if tier_errors else "未发现可下载媒体"
                raise RuntimeError(f"未能提取该推文媒体（可能为纯文字推文或 Cookie 已过期）：{detail}")

            # Move staged files atomically into NAS monthly folder (named by translated Chinese caption)
            now = datetime.now()
            target_dir = build_monthly_dir(self.settings.download_dir, "twitter", now)
            ts_prefix = now.strftime("%Y%m%d_%H%M%S")
            total_count = len(downloaded_staging_files)

            caption_stem = await build_translated_caption_stem(
                task.caption,
                proxy_url=self.settings.proxy_url,
                max_len=60,
            )
            if caption_stem:
                task.title = f"@{author_name} · {caption_stem[:36]}"

            saved_files: List[str] = []
            total_saved_bytes = 0

            for idx, staged in enumerate(downloaded_staging_files, start=1):
                ext = staged.suffix.lower()
                if ext not in MEDIA_EXTENSIONS:
                    ext = ".mp4"
                suffix = f"_{idx}" if total_count > 1 else ""
                if caption_stem:
                    stem = f"{caption_stem}{suffix}"
                else:
                    stem = f"{ts_prefix}_{author_name}_{tweet_id}{suffix}"
                final_path = make_unique_path(target_dir, stem, ext)
                atomic_move_file(staged, final_path)
                total_saved_bytes += final_path.stat().st_size
                saved_files.append(
                    final_path.relative_to(self.settings.download_dir).as_posix()
                )

            task.source_label = author_name
            task.saved_files = saved_files
            task.total_items = len(saved_files)
            task.completed_items = len(saved_files)
            task.downloaded_bytes = total_saved_bytes
            task.total_bytes = total_saved_bytes

            await self.db.record_dedup(
                dedup_key=task.dedup_key,
                source=TaskSource.TWITTER,
                task_id=task.id,
                title=task.title,
                saved_files=saved_files,
            )

        finally:
            shutil.rmtree(staging_dir, ignore_errors=True)

    def _http_proxy(self) -> Optional[str]:
        p = (self.settings.proxy_url or "").strip()
        if p.lower().startswith(("http://", "https://")):
            return p
        return None

    async def _try_fxtwitter(
        self,
        task: DownloadTask,
        tweet_id: str,
        staging_dir: Path,
        cancel_event: asyncio.Event,
        notifier: ProgressNotifier,
    ) -> Tuple[List[Path], Optional[str], str]:
        api_url = f"https://api.fxtwitter.com/status/{tweet_id}"
        timeout = aiohttp.ClientTimeout(total=15, sock_read=15)
        headers = {"User-Agent": "TGMediaSaver/1.0 (+https://github.com)"}
        http_proxy = self._http_proxy()

        async with aiohttp.ClientSession(headers=headers) as session:
            async with session.get(api_url, timeout=timeout, proxy=http_proxy) as resp:
                if resp.status != 200:
                    raise RuntimeError(f"HTTP {resp.status}")
                payload = await resp.json()

            tweet = payload.get("tweet")
            if not isinstance(tweet, dict):
                raise RuntimeError("返回数据结构异常")

            author = (tweet.get("author") or {}).get("screen_name")
            tweet_text = str(tweet.get("text") or "").strip()
            media_items = _pick_fxtwitter_media(tweet)
            if not media_items:
                raise RuntimeError("API 未返回媒体条目（可能受限或纯文字）")

            task.total_items = len(media_items)
            task.completed_items = 0
            await notifier(task, True)

            saved: List[Path] = []
            for idx, item in enumerate(media_items, start=1):
                if cancel_event.is_set():
                    raise TaskCancelledError("任务已取消")

                media_url = item["url"]
                if ".m3u8" in media_url.lower():
                    raise RuntimeError("检测到 HLS m3u8 流，交由 yt-dlp 处理")

                out_path = await self._stream_download(
                    session=session,
                    url=media_url,
                    staging_dir=staging_dir,
                    idx=idx,
                    fallback_ext=item["ext"],
                    task=task,
                    cancel_event=cancel_event,
                    notifier=notifier,
                )
                saved.append(out_path)
                task.completed_items = idx
                await notifier(task, False)

            return saved, author, tweet_text

    async def _stream_download(
        self,
        session: aiohttp.ClientSession,
        url: str,
        staging_dir: Path,
        idx: int,
        fallback_ext: str,
        task: DownloadTask,
        cancel_event: asyncio.Event,
        notifier: ProgressNotifier,
    ) -> Path:
        timeout = aiohttp.ClientTimeout(total=None, sock_connect=20, sock_read=60)
        async with session.get(url, timeout=timeout, proxy=self._http_proxy()) as resp:
            if resp.status != 200:
                raise RuntimeError(f"媒体流返回 HTTP {resp.status}")

            content_type = (resp.headers.get("Content-Type") or "").split(";")[0].strip().lower()
            ext = MIME_TO_EXT.get(content_type, fallback_ext)
            if ext not in MEDIA_EXTENSIONS:
                ext = fallback_ext if fallback_ext in MEDIA_EXTENSIONS else ".mp4"

            total = int(resp.headers.get("Content-Length") or 0)
            task.downloaded_bytes = 0
            task.total_bytes = total
            task.speed_bps = 0.0

            part_path = staging_dir / f"item_{idx:02d}.part"
            final_staged = staging_dir / f"item_{idx:02d}{ext}"

            received = 0
            last_t = time.monotonic()
            last_bytes = 0
            last_notify = 0.0

            try:
                with part_path.open("wb") as fh:
                    async for chunk in resp.content.iter_chunked(128 * 1024):
                        if cancel_event.is_set():
                            raise TaskCancelledError("任务已取消")
                        if not chunk:
                            continue
                        fh.write(chunk)
                        received += len(chunk)
                        task.downloaded_bytes = received

                        now_t = time.monotonic()
                        task.last_progress_mono = now_t
                        dt = now_t - last_t
                        if dt >= 0.4:
                            instant = max(0, received - last_bytes) / dt
                            task.speed_bps = (
                                instant if task.speed_bps <= 0 else (instant * 0.65 + task.speed_bps * 0.35)
                            )
                            last_t = now_t
                            last_bytes = received
                        if now_t - last_notify >= 0.8:
                            last_notify = now_t
                            await notifier(task, False)

                part_path.rename(final_staged)
                return final_staged
            except Exception:
                if part_path.exists():
                    try:
                        part_path.unlink()
                    except OSError:
                        pass
                raise

    async def _try_gallery_dl(
        self,
        task: DownloadTask,
        url: str,
        staging_dir: Path,
        cancel_event: asyncio.Event,
        notifier: ProgressNotifier,
    ) -> List[Path]:
        gdl_bin = _find_binary("gallery-dl")
        if not gdl_bin:
            raise RuntimeError("未安装 gallery-dl")

        cmd = [
            gdl_bin,
            "--no-mtime",
            "--write-metadata",
            "--directory",
            str(staging_dir),
            "-o",
            "extractor.twitter.videos=true",
            "-o",
            "extractor.twitter.text-tweets=false",
            "-o",
            "extractor.twitter.filename={tweet_id}_{num}.{extension}",
        ]
        if self._has_cookies():
            cmd.extend(["--cookies", str(self.settings.cookies_file)])
        if self.settings.proxy_url:
            cmd.extend(["--proxy", self.settings.proxy_url])
        cmd.append(url)

        rc, stderr_text = await self._run_cancellable_process(
            cmd=cmd,
            cancel_event=cancel_event,
            on_line=None,
        )
        files = self._collect_media_files(staging_dir)
        if files:
            task.total_items = len(files)
            task.completed_items = len(files)
            await notifier(task, False)
            return files

        if rc != 0:
            raise RuntimeError(stderr_text.strip().splitlines()[-1] if stderr_text.strip() else f"exit {rc}")
        return []

    async def _try_ytdlp(
        self,
        task: DownloadTask,
        url: str,
        staging_dir: Path,
        cancel_event: asyncio.Event,
        notifier: ProgressNotifier,
    ) -> List[Path]:
        ytdlp_bin = _find_binary("yt-dlp")
        if not ytdlp_bin:
            raise RuntimeError("未安装 yt-dlp")

        output_tpl = str(staging_dir / "yt_%(id)s_%(autonumber)s.%(ext)s")
        cmd = [
            ytdlp_bin,
            "--no-playlist",
            "--newline",
            "--no-mtime",
            "--write-info-json",
            "--merge-output-format",
            "mp4",
            "-f",
            "bv*[ext=mp4]+ba[ext=m4a]/b[ext=mp4]/bv*+ba/b",
            "-o",
            output_tpl,
        ]
        if self._has_cookies():
            cmd.extend(["--cookies", str(self.settings.cookies_file)])
        if self.settings.proxy_url:
            cmd.extend(["--proxy", self.settings.proxy_url])
        cmd.append(url)

        last_notify = 0.0

        async def handle_line(line: str) -> None:
            nonlocal last_notify
            m = YTDLP_PROGRESS_RE.search(line)
            if not m:
                return
            pct = float(m.group("pct"))
            total_b = _to_bytes(m.group("total"), m.group("unit"))
            task.total_bytes = total_b
            task.downloaded_bytes = int(total_b * (pct / 100.0))
            task.last_progress_mono = time.monotonic()
            if m.group("speed") and m.group("sunit"):
                task.speed_bps = float(_to_bytes(m.group("speed"), m.group("sunit")))
            now_t = time.monotonic()
            if now_t - last_notify >= 0.8:
                last_notify = now_t
                await notifier(task, False)

        rc, stderr_text = await self._run_cancellable_process(
            cmd=cmd,
            cancel_event=cancel_event,
            on_line=handle_line,
        )
        files = self._collect_media_files(staging_dir)
        if files:
            task.total_items = len(files)
            task.completed_items = len(files)
            await notifier(task, False)
            return files

        if rc != 0:
            raise RuntimeError(stderr_text.strip().splitlines()[-1] if stderr_text.strip() else f"exit {rc}")
        return []

    async def _run_cancellable_process(
        self,
        cmd: List[str],
        cancel_event: asyncio.Event,
        on_line: Optional[Any] = None,
    ) -> Tuple[int, str]:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

        stderr_chunks: List[str] = []

        async def read_stdout() -> None:
            assert proc.stdout is not None
            while True:
                raw = await proc.stdout.readline()
                if not raw:
                    break
                line = raw.decode("utf-8", errors="replace").strip()
                if on_line and line:
                    await on_line(line)

        async def read_stderr() -> None:
            assert proc.stderr is not None
            while True:
                raw = await proc.stderr.readline()
                if not raw:
                    break
                stderr_chunks.append(raw.decode("utf-8", errors="replace"))

        async def watch_cancel() -> None:
            await cancel_event.wait()
            if proc.returncode is None:
                try:
                    proc.terminate()
                except ProcessLookupError:
                    return
                try:
                    await asyncio.wait_for(proc.wait(), timeout=3.0)
                except asyncio.TimeoutError:
                    try:
                        proc.kill()
                    except ProcessLookupError:
                        pass

        stdout_task = asyncio.create_task(read_stdout())
        stderr_task = asyncio.create_task(read_stderr())
        cancel_task = asyncio.create_task(watch_cancel())

        try:
            rc = await proc.wait()
            await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)
            if cancel_event.is_set():
                raise TaskCancelledError("外部下载进程已取消")
            return rc, "".join(stderr_chunks)
        except asyncio.CancelledError:
            if proc.returncode is None:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
            raise
        finally:
            cancel_task.cancel()
            await asyncio.gather(cancel_task, return_exceptions=True)

    @staticmethod
    def _extract_staging_metadata(directory: Path) -> Tuple[Optional[str], str]:
        """Extract author and tweet text from gallery-dl .json or yt-dlp .info.json sidecars."""
        if not directory.exists():
            return None, ""
        author: Optional[str] = None
        text: str = ""
        for jf in sorted(directory.rglob("*.json")):
            if not jf.is_file():
                continue
            try:
                data = json.loads(jf.read_text(encoding="utf-8", errors="replace"))
            except Exception:
                continue
            if not isinstance(data, dict):
                continue
            # gallery-dl twitter metadata format
            if not author:
                a_obj = data.get("author") or data.get("user")
                if isinstance(a_obj, dict) and a_obj.get("name"):
                    author = str(a_obj["name"]).strip()
                elif data.get("uploader_id"):
                    author = str(data["uploader_id"]).strip()
            if not text:
                for key in ("content", "description", "full_text", "title"):
                    val = str(data.get(key) or "").strip()
                    if val:
                        # yt-dlp title often looks like "Author - Tweet text"; strip leading "Author - "
                        if key == "title" and " - " in val:
                            val = val.split(" - ", 1)[1].strip()
                        if val:
                            text = val
                            break
            if author and text:
                break
        return author, text

    @staticmethod
    def _collect_media_files(directory: Path) -> List[Path]:
        if not directory.exists():
            return []
        files = [
            p
            for p in directory.rglob("*")
            if p.is_file()
            and not p.name.endswith(".part")
            and p.suffix.lower() in MEDIA_EXTENSIONS
        ]
        files.sort(key=lambda p: p.name)
        return files

    @staticmethod
    def _clear_dir(directory: Path) -> None:
        if not directory.exists():
            return
        for child in list(directory.iterdir()):
            if child.is_dir():
                shutil.rmtree(child, ignore_errors=True)
            else:
                try:
                    child.unlink()
                except OSError:
                    pass
