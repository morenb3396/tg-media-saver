from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional


class TaskSource(str, Enum):
    TELEGRAM = "telegram"
    TWITTER = "twitter"


class TaskStatus(str, Enum):
    QUEUED = "queued"
    DOWNLOADING = "downloading"
    COMPLETED = "completed"
    SKIPPED = "skipped"
    CANCELLED = "cancelled"
    FAILED = "failed"

    @property
    def is_terminal(self) -> bool:
        return self in {
            TaskStatus.COMPLETED,
            TaskStatus.SKIPPED,
            TaskStatus.CANCELLED,
            TaskStatus.FAILED,
        }


def now_iso() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


@dataclass
class DownloadTask:
    id: str
    source: TaskSource
    status: TaskStatus = TaskStatus.QUEUED
    title: str = ""
    source_label: str = ""
    dedup_key: str = ""
    caption: str = ""
    url: str = ""
    tg_chat_id: Optional[int] = None
    tg_message_ids: List[int] = field(default_factory=list)
    status_message_id: Optional[int] = None
    total_items: int = 1
    completed_items: int = 0
    downloaded_bytes: int = 0
    total_bytes: int = 0
    speed_bps: float = 0.0
    saved_files: List[str] = field(default_factory=list)
    error_message: str = ""
    created_at: str = field(default_factory=now_iso)
    updated_at: str = field(default_factory=now_iso)
    finished_at: Optional[str] = None
    # Runtime-only timestamp (not stored in SQLite) to decay stale speed when stalled
    last_progress_mono: float = field(default=0.0, repr=False)

    @property
    def effective_speed_bps(self) -> float:
        if self.status != TaskStatus.DOWNLOADING or self.speed_bps <= 0:
            return 0.0
        if self.last_progress_mono <= 0:
            return self.speed_bps
        age = time.monotonic() - self.last_progress_mono
        if age <= 3.5:
            return self.speed_bps
        if age >= 12.0:
            return 0.0
        # Smooth linear decay between 3.5s and 12s of silence
        return self.speed_bps * max(0.0, 1.0 - (age - 3.5) / 8.5)

    @property
    def progress_ratio(self) -> float:
        if self.status in {TaskStatus.COMPLETED, TaskStatus.SKIPPED}:
            return 1.0
        if self.total_items > 1:
            item_frac = 0.0
            if self.total_bytes > 0:
                item_frac = min(1.0, self.downloaded_bytes / self.total_bytes)
            base = min(self.completed_items, self.total_items)
            if base >= self.total_items:
                return 1.0
            return min(0.99, (base + item_frac) / self.total_items)
        if self.total_bytes > 0:
            return min(1.0, self.downloaded_bytes / self.total_bytes)
        return 0.0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "source": self.source.value,
            "status": self.status.value,
            "title": self.title,
            "source_label": self.source_label,
            "dedup_key": self.dedup_key,
            "caption": self.caption,
            "url": self.url,
            "tg_chat_id": self.tg_chat_id,
            "tg_message_ids": list(self.tg_message_ids),
            "status_message_id": self.status_message_id,
            "total_items": self.total_items,
            "completed_items": self.completed_items,
            "downloaded_bytes": self.downloaded_bytes,
            "total_bytes": self.total_bytes,
            "speed_bps": round(self.effective_speed_bps, 1),
            "progress_percent": round(self.progress_ratio * 100, 1),
            "saved_files": list(self.saved_files),
            "error_message": self.error_message,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "finished_at": self.finished_at,
        }
