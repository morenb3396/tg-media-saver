from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Optional, Set
from urllib.parse import urlparse

try:
    from dotenv import load_dotenv

    load_dotenv()
except Exception:
    pass


def _parse_int(value: Any, default: int) -> int:
    if value is None:
        return default
    raw = str(value).strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _parse_float(value: Any, default: float) -> float:
    if value is None:
        return default
    raw = str(value).strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def parse_user_ids(raw: Any) -> Set[int]:
    if raw is None:
        return set()
    if isinstance(raw, (list, set, tuple)):
        tokens = [str(x) for x in raw]
    else:
        tokens = str(raw).replace(";", ",").replace("\n", ",").split(",")
    result: Set[int] = set()
    for part in tokens:
        token = part.strip()
        if not token:
            continue
        try:
            result.add(int(token))
        except ValueError:
            continue
    return result


@dataclass
class Settings:
    tg_api_id: int = 0
    tg_api_hash: str = ""
    tg_bot_token: str = ""
    allowed_user_ids: Set[int] = field(default_factory=set)

    download_dir: Path = Path("/downloads")
    data_dir: Path = Path("/data")
    cookies_file: Path = Path("/data/cookies.txt")
    proxy_url: str = ""

    web_host: str = "0.0.0.0"
    web_port: int = 8080

    max_concurrent_tg: int = 2
    max_concurrent_twitter: int = 2
    tg_download_workers: int = 6
    progress_update_interval: float = 2.0
    album_debounce_seconds: float = 1.5
    log_level: str = "INFO"

    @property
    def db_path(self) -> Path:
        return self.data_dir / "saver.db"

    @property
    def session_path(self) -> Path:
        return self.data_dir / "bot"

    @property
    def temp_dir(self) -> Path:
        return self.data_dir / "tmp"

    @property
    def config_file(self) -> Path:
        return self.data_dir / "config.json"

    def ensure_directories(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.temp_dir.mkdir(parents=True, exist_ok=True)
        self.download_dir.mkdir(parents=True, exist_ok=True)
        (self.download_dir / "telegram").mkdir(parents=True, exist_ok=True)
        (self.download_dir / "twitter").mkdir(parents=True, exist_ok=True)

    @classmethod
    def from_env(cls) -> "Settings":
        default_data = "./data" if os.name == "nt" else "/data"
        default_download = "./downloads" if os.name == "nt" else "/downloads"

        data_raw = os.getenv("DATA_DIR", "").strip() or os.getenv("NAS_DATA_DIR", "").strip()
        download_raw = os.getenv("DOWNLOAD_DIR", "").strip() or os.getenv("NAS_DOWNLOAD_DIR", "").strip()
        data_dir = Path(data_raw) if data_raw else Path(default_data)
        download_dir = Path(download_raw) if download_raw else Path(default_download)
        cookies_raw = os.getenv("COOKIES_FILE", "").strip()
        cookies_file = Path(cookies_raw) if cookies_raw else data_dir / "cookies.txt"

        settings = cls(
            tg_api_id=_parse_int(os.getenv("TG_API_ID"), 0),
            tg_api_hash=os.getenv("TG_API_HASH", "").strip(),
            tg_bot_token=os.getenv("TG_BOT_TOKEN", "").strip(),
            allowed_user_ids=parse_user_ids(os.getenv("ALLOWED_USER_IDS", "")),
            download_dir=download_dir,
            data_dir=data_dir,
            cookies_file=cookies_file,
            proxy_url=os.getenv("PROXY_URL", "").strip(),
            web_host=os.getenv("WEB_HOST", "0.0.0.0").strip() or "0.0.0.0",
            web_port=_parse_int(os.getenv("WEB_PORT"), 8080),
            max_concurrent_tg=max(1, _parse_int(os.getenv("MAX_CONCURRENT_TG"), 2)),
            max_concurrent_twitter=max(1, _parse_int(os.getenv("MAX_CONCURRENT_TWITTER"), 2)),
            tg_download_workers=max(1, min(16, _parse_int(os.getenv("TG_DOWNLOAD_WORKERS"), 6))),
            progress_update_interval=max(1.0, _parse_float(os.getenv("PROGRESS_UPDATE_INTERVAL"), 2.0)),
            album_debounce_seconds=max(0.5, _parse_float(os.getenv("ALBUM_DEBOUNCE_SECONDS"), 1.5)),
            log_level=os.getenv("LOG_LEVEL", "INFO").strip().upper() or "INFO",
        )
        settings.load_overrides()
        return settings

    def load_overrides(self) -> None:
        """Overlay persisted settings from data/config.json if present."""
        if not self.config_file.is_file():
            return
        try:
            raw = json.loads(self.config_file.read_text(encoding="utf-8"))
        except Exception:
            return
        if not isinstance(raw, dict):
            return

        if "tg_api_id" in raw:
            self.tg_api_id = _parse_int(raw.get("tg_api_id"), 0)
        if "tg_api_hash" in raw:
            self.tg_api_hash = str(raw.get("tg_api_hash") or "").strip()
        if "tg_bot_token" in raw:
            self.tg_bot_token = str(raw.get("tg_bot_token") or "").strip()
        if "allowed_user_ids" in raw:
            self.allowed_user_ids = parse_user_ids(raw.get("allowed_user_ids"))
        if "download_dir" in raw and str(raw.get("download_dir") or "").strip():
            self.download_dir = Path(str(raw["download_dir"]).strip())
        if "proxy_url" in raw:
            self.proxy_url = str(raw.get("proxy_url") or "").strip()
        if "max_concurrent_tg" in raw:
            self.max_concurrent_tg = max(1, min(10, _parse_int(raw.get("max_concurrent_tg"), 2)))
        if "max_concurrent_twitter" in raw:
            self.max_concurrent_twitter = max(
                1, min(10, _parse_int(raw.get("max_concurrent_twitter"), 2))
            )
        if "tg_download_workers" in raw:
            self.tg_download_workers = max(
                1, min(16, _parse_int(raw.get("tg_download_workers"), 8))
            )

    def apply_updates(self, data: Dict[str, Any]) -> None:
        """Apply updates from Web UI and persist to data/config.json."""
        if "tg_api_id" in data:
            self.tg_api_id = _parse_int(data.get("tg_api_id"), 0)
        if "tg_api_hash" in data:
            self.tg_api_hash = str(data.get("tg_api_hash") or "").strip()
        if "tg_bot_token" in data:
            self.tg_bot_token = str(data.get("tg_bot_token") or "").strip()
        if "allowed_user_ids" in data:
            self.allowed_user_ids = parse_user_ids(data.get("allowed_user_ids"))
        if "download_dir" in data and str(data.get("download_dir") or "").strip():
            self.download_dir = Path(str(data["download_dir"]).strip())
        if "proxy_url" in data:
            self.proxy_url = str(data.get("proxy_url") or "").strip()
        if "max_concurrent_tg" in data:
            self.max_concurrent_tg = max(1, min(10, _parse_int(data.get("max_concurrent_tg"), 2)))
        if "max_concurrent_twitter" in data:
            self.max_concurrent_twitter = max(
                1, min(10, _parse_int(data.get("max_concurrent_twitter"), 2))
            )
        if "tg_download_workers" in data:
            self.tg_download_workers = max(
                1, min(16, _parse_int(data.get("tg_download_workers"), 8))
            )

        self.ensure_directories()
        self.save_overrides()

    def save_overrides(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        payload = self.to_editable_dict()
        tmp = self.config_file.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        tmp.replace(self.config_file)

    def to_editable_dict(self) -> Dict[str, Any]:
        return {
            "tg_api_id": str(self.tg_api_id) if self.tg_api_id else "",
            "tg_api_hash": self.tg_api_hash,
            "tg_bot_token": self.tg_bot_token,
            "allowed_user_ids": ",".join(str(uid) for uid in sorted(self.allowed_user_ids)),
            "download_dir": str(self.download_dir),
            "proxy_url": self.proxy_url,
            "max_concurrent_tg": self.max_concurrent_tg,
            "max_concurrent_twitter": self.max_concurrent_twitter,
            "tg_download_workers": self.tg_download_workers,
        }

    def get_telethon_proxy(self) -> Optional[Dict[str, Any]]:
        if not self.proxy_url:
            return None
        parsed = urlparse(self.proxy_url)
        scheme = (parsed.scheme or "").lower()
        host = parsed.hostname
        port = parsed.port
        if not host or not port:
            return None
        try:
            import python_socks

            scheme_map = {
                "socks5": python_socks.ProxyType.SOCKS5,
                "socks5h": python_socks.ProxyType.SOCKS5,
                "socks4": python_socks.ProxyType.SOCKS4,
                "http": python_socks.ProxyType.HTTP,
                "https": python_socks.ProxyType.HTTP,
            }
            ptype = scheme_map.get(scheme)
            if ptype is None:
                return None
            result: Dict[str, Any] = {
                "proxy_type": ptype,
                "addr": host,
                "port": port,
                "rdns": True,
            }
            if parsed.username:
                result["username"] = parsed.username
            if parsed.password:
                result["password"] = parsed.password
            return result
        except Exception:
            return None

    def validate_bot_credentials(self) -> None:
        missing = []
        if not self.tg_api_id or self.tg_api_id == 12345678:
            missing.append("TG_API_ID")
        if not self.tg_api_hash or "your_api_hash" in self.tg_api_hash:
            missing.append("TG_API_HASH")
        if not self.tg_bot_token or "AAxxxx" in self.tg_bot_token:
            missing.append("TG_BOT_TOKEN")
        if not self.allowed_user_ids:
            missing.append("ALLOWED_USER_IDS")
        if missing:
            raise ValueError(f"缺少或未填写有效配置: {', '.join(missing)}")
