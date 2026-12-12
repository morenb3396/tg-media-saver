from __future__ import annotations

import logging
import re
from collections import OrderedDict
from typing import Optional

import aiohttp

logger = logging.getLogger(__name__)

_URL_RE = re.compile(r"https?://\S+|(?:www\.|t\.co/|x\.com/|twitter\.com/)\S+", re.IGNORECASE)
_INVISIBLE_RE = re.compile(r"[\x00-\x1f\x7f\u200b-\u200f\u202a-\u202e\ufeff]+")
_ILLEGAL_FS_RE = re.compile(r'[\\/:*?"<>|]+')
_WINDOWS_RESERVED_NAMES = {
    "CON",
    "PRN",
    "AUX",
    "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
}

# Character-class matchers for fast, zero-dependency language detection
_CJK_RE = re.compile(r"[\u4e00-\u9fff\u3400-\u4dbf]")
_KANA_RE = re.compile(r"[\u3040-\u309f\u30a0-\u30ff\uff66-\uff9f]")
_HANGUL_RE = re.compile(r"[\uac00-\ud7af\u1100-\u11ff\u3130-\u318f]")
_OTHER_NON_ZH_SCRIPT_RE = re.compile(
    r"[\u0400-\u04ff\u0590-\u05ff\u0600-\u06ff\u0900-\u097f\u0e00-\u0e7f\u0370-\u03ff]"
)
_LATIN_RE = re.compile(r"[A-Za-z\u00c0-\u024f]")

# In-memory LRU cache so albums & multi-photo tweets translate each caption only once
_TRANSLATION_CACHE: "OrderedDict[str, str]" = OrderedDict()
_MAX_CACHE_SIZE = 512


def _cache_get(key: str) -> Optional[str]:
    val = _TRANSLATION_CACHE.get(key)
    if val is not None:
        _TRANSLATION_CACHE.move_to_end(key)
    return val


def _cache_put(key: str, value: str) -> None:
    _TRANSLATION_CACHE[key] = value
    _TRANSLATION_CACHE.move_to_end(key)
    while len(_TRANSLATION_CACHE) > _MAX_CACHE_SIZE:
        _TRANSLATION_CACHE.popitem(last=False)


def clean_caption_for_naming(text: str) -> str:
    """Strip URLs, invisible control characters, and collapse whitespace from a media caption."""
    if not text:
        return ""
    cleaned = _URL_RE.sub(" ", text)
    cleaned = _INVISIBLE_RE.sub(" ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    # Ignore captions that consist solely of punctuation / symbols / hashtags with no real words
    if not re.search(r"[\w\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af]", cleaned):
        return ""
    return cleaned


def needs_chinese_translation(text: str) -> bool:
    """
    Determine whether `text` is predominantly foreign (English, Japanese, Korean, Russian, etc.)
    and should be auto-translated to Simplified Chinese.
    """
    if not text:
        return False

    cjk = len(_CJK_RE.findall(text))
    kana = len(_KANA_RE.findall(text))
    hangul = len(_HANGUL_RE.findall(text))
    other_script = len(_OTHER_NON_ZH_SCRIPT_RE.findall(text))
    latin = len(_LATIN_RE.findall(text))

    # Japanese (often mixes Kanji with Hiragana/Katakana)
    if kana >= 2 or (kana >= 1 and kana / max(1, kana + cjk) >= 0.15):
        return True
    # Korean
    if hangul >= 1:
        return True
    # Cyrillic / Arabic / Thai / Greek / Hebrew / Devanagari
    if other_script >= 2:
        return True
    # Predominantly Chinese (allows mixed English acronyms/tags like "绝区零 4K HDR")
    if cjk >= 2 and cjk * 2 >= latin:
        return False
    # English / European Latin-script languages
    if latin >= 3 and (cjk == 0 or latin > cjk * 2):
        return True
    return False


def sanitize_caption_filename(text: str, max_len: int = 60, max_utf8_bytes: int = 180) -> str:
    """
    Convert a caption or translated Chinese text into a clean, readable cross-platform
    filename stem (safe on Windows, Linux, macOS, SMB, Synology/Unraid/TrueNAS).
    """
    if not text:
        return ""
    cleaned = _INVISIBLE_RE.sub(" ", text)
    cleaned = _ILLEGAL_FS_RE.sub(" ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" ._-")
    if not cleaned:
        return ""

    if len(cleaned) > max_len:
        cleaned = cleaned[:max_len].rstrip(" ._-")

    # Enforce UTF-8 byte budget (< 255 bytes Linux filename limit, leaving room for suffix + ext)
    while cleaned and len(cleaned.encode("utf-8")) > max_utf8_bytes:
        cleaned = cleaned[:-1].rstrip(" ._-")

    if not cleaned:
        return ""
    if cleaned.upper() in _WINDOWS_RESERVED_NAMES:
        cleaned = f"{cleaned}_media"
    return cleaned


async def translate_to_zh(
    text: str,
    proxy_url: str = "",
    timeout_sec: float = 6.0,
) -> str:
    """
    Translate foreign text to Simplified Chinese using free, keyless endpoints.
    Never raises on network errors — gracefully falls back to the original text.
    """
    src = (text or "").strip()
    if not src:
        return ""

    cached = _cache_get(src)
    if cached is not None:
        return cached

    http_proxy = (
        proxy_url.strip()
        if (proxy_url or "").strip().lower().startswith(("http://", "https://"))
        else None
    )
    timeout = aiohttp.ClientTimeout(total=timeout_sec, sock_connect=3.5, sock_read=timeout_sec)
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

    translated = ""
    try:
        async with aiohttp.ClientSession(headers=headers) as session:
            # Engine 1: Google Translate GTX endpoint (fast, accurate for EN/JA/KO/EU)
            try:
                async with session.get(
                    "https://translate.googleapis.com/translate_a/single",
                    params={
                        "client": "gtx",
                        "sl": "auto",
                        "tl": "zh-CN",
                        "dt": "t",
                        "q": src,
                    },
                    timeout=timeout,
                    proxy=http_proxy,
                ) as resp:
                    if resp.status == 200:
                        data = await resp.json(content_type=None)
                        if isinstance(data, list) and data and isinstance(data[0], list):
                            parts = [
                                str(seg[0])
                                for seg in data[0]
                                if isinstance(seg, list) and seg and seg[0]
                            ]
                            translated = "".join(parts).strip()
            except Exception as exc:
                logger.debug("Google GTX 翻译失败 (%s)，尝试备用接口", exc)

            # Engine 2: Google Chrome-extension fallback endpoint
            if not translated:
                try:
                    async with session.get(
                        "https://clients5.google.com/translate_a/t",
                        params={
                            "client": "dict-chrome-ex",
                            "sl": "auto",
                            "tl": "zh-CN",
                            "q": src,
                        },
                        timeout=timeout,
                        proxy=http_proxy,
                    ) as resp:
                        if resp.status == 200:
                            data = await resp.json(content_type=None)
                            if isinstance(data, list) and data:
                                first = data[0]
                                if isinstance(first, list) and first:
                                    translated = str(first[0]).strip()
                                elif isinstance(first, str):
                                    translated = first.strip()
                except Exception as exc:
                    logger.debug("备用翻译接口失败 (%s)，回退原文", exc)
    except Exception as exc:
        logger.debug("翻译客户端异常 (%s)，回退原文", exc)

    result = translated or src
    if translated:
        _cache_put(src, result)
    return result


async def build_translated_caption_stem(
    caption: str,
    *,
    proxy_url: str = "",
    max_len: int = 60,
) -> str:
    """
    Clean a caption, auto-translate it to Chinese if it is in a foreign language,
    and return a filesystem-safe filename stem (or "" if the caption has no usable text).
    """
    cleaned = clean_caption_for_naming(caption)
    if not cleaned:
        return ""

    # Truncate overly long essays before sending to translation API
    snippet = cleaned[:240]
    if needs_chinese_translation(snippet):
        translated = await translate_to_zh(snippet, proxy_url=proxy_url)
        if translated and translated != snippet:
            logger.info("外文文案已自动翻译命名: %s -> %s", snippet[:48], translated[:48])
        candidate = translated or snippet
    else:
        candidate = snippet

    return sanitize_caption_filename(candidate, max_len=max_len)
