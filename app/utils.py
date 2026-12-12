from __future__ import annotations

import os
import re
import shutil
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlparse

import aiohttp

TWITTER_HOSTS = {
    "twitter.com",
    "www.twitter.com",
    "mobile.twitter.com",
    "m.twitter.com",
    "x.com",
    "www.x.com",
    "mobile.x.com",
    "fxtwitter.com",
    "www.fxtwitter.com",
    "vxtwitter.com",
    "www.vxtwitter.com",
    "fixupx.com",
    "www.fixupx.com",
    "fixvx.com",
    "www.fixvx.com",
}

URL_PATTERN = re.compile(r"https?://[^\s<>\"'\]\)]+", re.IGNORECASE)
TWEET_PATH_PATTERN = re.compile(
    r"^/(?:(?P<author>[A-Za-z0-9_]+)/status|i/web/status|i/status)/(?P<tweet_id>\d+)",
    re.IGNORECASE,
)

MEDIA_EXTENSIONS = {
    ".jpg",
    ".jpeg",
    ".png",
    ".webp",
    ".gif",
    ".bmp",
    ".heic",
    ".avif",
    ".mp4",
    ".mov",
    ".mkv",
    ".webm",
    ".avi",
    ".m4v",
    ".flv",
    ".ts",
}

MIME_TO_EXT = {
    "image/jpeg": ".jpg",
    "image/jpg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
    "image/gif": ".gif",
    "image/bmp": ".bmp",
    "image/heic": ".heic",
    "image/avif": ".avif",
    "video/mp4": ".mp4",
    "video/quicktime": ".mov",
    "video/x-matroska": ".mkv",
    "video/webm": ".webm",
    "video/x-msvideo": ".avi",
    "video/x-m4v": ".m4v",
    "video/mpeg": ".mpeg",
}


def strip_url_punctuation(url: str) -> str:
    return url.rstrip(".,;:!?)}]>'\"，。；：！？）】》")


def parse_twitter_url(url: str) -> Optional[Tuple[str, str, str]]:
    """
    Parse a Twitter/X URL.
    Returns (canonical_url, tweet_id, author_hint) or None if not a tweet status URL.
    """
    cleaned = strip_url_punctuation(url.strip())
    parsed = urlparse(cleaned)
    host = (parsed.hostname or "").lower()
    if host not in TWITTER_HOSTS:
        return None
    match = TWEET_PATH_PATTERN.match(parsed.path)
    if not match:
        return None
    tweet_id = match.group("tweet_id")
    author = match.group("author") or "i"
    canonical = f"https://x.com/{author}/status/{tweet_id}"
    return canonical, tweet_id, author


def extract_candidate_urls(text: str) -> Tuple[List[Tuple[str, str, str]], List[str]]:
    """
    Extract Twitter/X status URLs and t.co short URLs from arbitrary message text.
    Returns:
      - direct_tweets: deduplicated list of (canonical_url, tweet_id, author_hint)
      - short_urls: deduplicated list of t.co URLs that need redirect resolution
    """
    if not text:
        return [], []

    direct_tweets: List[Tuple[str, str, str]] = []
    seen_ids = set()
    short_urls: List[str] = []
    seen_shorts = set()

    for raw in URL_PATTERN.findall(text):
        cleaned = strip_url_punctuation(raw)
        parsed = urlparse(cleaned)
        host = (parsed.hostname or "").lower()

        if host == "t.co" and parsed.path.strip("/"):
            if cleaned not in seen_shorts:
                seen_shorts.add(cleaned)
                short_urls.append(cleaned)
            continue

        parsed_tweet = parse_twitter_url(cleaned)
        if parsed_tweet:
            _, tweet_id, _ = parsed_tweet
            if tweet_id not in seen_ids:
                seen_ids.add(tweet_id)
                direct_tweets.append(parsed_tweet)

    return direct_tweets, short_urls


async def resolve_tco_url(
    url: str,
    session: Optional[aiohttp.ClientSession] = None,
    timeout_sec: float = 10.0,
    proxy_url: str = "",
) -> Optional[Tuple[str, str, str]]:
    """Resolve a t.co short link and return parsed Twitter URL if it leads to a tweet."""
    close_session = session is None
    if session is None:
        session = aiohttp.ClientSession()
    http_proxy = proxy_url if proxy_url.lower().startswith(("http://", "https://")) else None
    try:
        timeout = aiohttp.ClientTimeout(total=timeout_sec)
        async with session.get(
            url,
            allow_redirects=True,
            timeout=timeout,
            proxy=http_proxy,
            headers={"User-Agent": "Mozilla/5.0"},
        ) as resp:
            return parse_twitter_url(str(resp.url))
    except Exception:
        return None
    finally:
        if close_session:
            await session.close()


def atomic_move_file(src: Path, dst: Path) -> Path:
    """
    Move `src` to `dst` atomically even across Docker/NAS mount boundaries:
    - Same filesystem: direct os.replace (instant).
    - Cross filesystem: copy into hidden dotfile in dst.parent, then os.replace,
      so NAS media indexers (Synology Photos / Immich / Emby) never see partial files.
    """
    dst.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.replace(str(src), str(dst))
        return dst
    except OSError:
        hidden_tmp = dst.parent / f".{dst.name}.tmp"
        try:
            shutil.copy2(str(src), str(hidden_tmp))
            os.replace(str(hidden_tmp), str(dst))
        except Exception:
            if hidden_tmp.exists():
                try:
                    hidden_tmp.unlink()
                except OSError:
                    pass
            raise
        try:
            src.unlink()
        except OSError:
            pass
        return dst


def sanitize_filename(name: str, max_len: int = 36, fallback: str = "media") -> str:
    if not name:
        return fallback
    # Replace path separators and illegal characters across Windows/Linux/SMB
    cleaned = re.sub(r'[\\/:*?"<>|\r\n\t]+', "_", name)
    cleaned = re.sub(r"[\x00-\x1f\x7f]+", "", cleaned)
    cleaned = re.sub(r"\s+", "_", cleaned)
    cleaned = re.sub(r"_+", "_", cleaned).strip("._- ")
    if not cleaned:
        return fallback
    if len(cleaned) > max_len:
        cleaned = cleaned[:max_len].rstrip("._- ")
    return cleaned or fallback


def build_monthly_dir(download_dir: Path, source: str, dt: Optional[datetime] = None) -> Path:
    now = dt or datetime.now()
    folder = download_dir / source / now.strftime("%Y-%m")
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def make_unique_path(directory: Path, stem: str, ext: str) -> Path:
    ext = ext if ext.startswith(".") else f".{ext}"
    ext = ext.lower()
    candidate = directory / f"{stem}{ext}"
    if not candidate.exists():
        return candidate
    idx = 2
    while True:
        candidate = directory / f"{stem}_{idx}{ext}"
        if not candidate.exists():
            return candidate
        idx += 1


def format_bytes(num_bytes: int) -> str:
    if num_bytes <= 0:
        return "0 B"
    units = ["B", "KB", "MB", "GB", "TB"]
    value = float(num_bytes)
    for unit in units:
        if value < 1024.0 or unit == units[-1]:
            if unit == "B":
                return f"{int(value)} B"
            return f"{value:.2f} {unit}"
        value /= 1024.0
    return f"{num_bytes} B"


def format_speed(bps: float) -> str:
    if bps <= 0:
        return "--"
    return f"{format_bytes(int(bps))}/s"


def render_progress_bar(ratio: float, width: int = 12) -> str:
    clamped = max(0.0, min(1.0, ratio))
    filled = int(round(clamped * width))
    return "█" * filled + "░" * (width - filled)


def inspect_cookies_file(path: Path) -> Dict[str, object]:
    if not path.exists():
        return {
            "exists": False,
            "size": 0,
            "updated_at": None,
            "line_count": 0,
            "has_auth_token": False,
            "has_ct0": False,
            "valid": False,
        }
    try:
        content = path.read_text(encoding="utf-8", errors="replace")
        stat = path.stat()
        lines = [
            ln
            for ln in content.splitlines()
            if ln.strip() and not ln.lstrip().startswith("#")
        ]
        has_auth = any("\tauth_token\t" in ln or "auth_token" in ln for ln in lines)
        has_ct0 = any("\tct0\t" in ln or "ct0" in ln for ln in lines)
        return {
            "exists": True,
            "size": stat.st_size,
            "updated_at": datetime.fromtimestamp(stat.st_mtime).strftime("%Y-%m-%d %H:%M:%S"),
            "line_count": len(lines),
            "has_auth_token": has_auth,
            "has_ct0": has_ct0,
            "valid": len(lines) > 0 and (has_auth or has_ct0),
        }
    except Exception:
        return {
            "exists": True,
            "size": 0,
            "updated_at": None,
            "line_count": 0,
            "has_auth_token": False,
            "has_ct0": False,
            "valid": False,
        }


def get_disk_usage_info(path: Path) -> Dict[str, object]:
    try:
        stat = os.statvfs(path)  # Unix/Linux NAS
        total = stat.f_blocks * stat.f_frsize
        free = stat.f_bavail * stat.f_frsize
        used = total - free
        return {
            "total_bytes": total,
            "used_bytes": used,
            "free_bytes": free,
            "total_human": format_bytes(total),
            "free_human": format_bytes(free),
        }
    except AttributeError:
        # Windows fallback
        import shutil

        usage = shutil.disk_usage(path)
        return {
            "total_bytes": usage.total,
            "used_bytes": usage.used,
            "free_bytes": usage.free,
            "total_human": format_bytes(usage.total),
            "free_human": format_bytes(usage.free),
        }
    except Exception:
        return {
            "total_bytes": 0,
            "used_bytes": 0,
            "free_bytes": 0,
            "total_human": "--",
            "free_human": "--",
        }
