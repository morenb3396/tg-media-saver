from __future__ import annotations

import logging
import sys
from collections import deque
from datetime import datetime
from typing import Deque, Dict, List, Optional


class RingBufferHandler(logging.Handler):
    """Stores recent log records in memory for the Web dashboard."""

    def __init__(self, max_records: int = 500) -> None:
        super().__init__()
        self._records: Deque[Dict[str, str]] = deque(maxlen=max_records)

    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = self.format(record)
            self._records.append(
                {
                    "timestamp": datetime.fromtimestamp(record.created).strftime(
                        "%Y-%m-%d %H:%M:%S"
                    ),
                    "level": record.levelname,
                    "logger": record.name,
                    "message": msg,
                }
            )
        except Exception:
            self.handleError(record)

    def get_logs(self, level: Optional[str] = None, limit: int = 200) -> List[Dict[str, str]]:
        items = list(self._records)
        if level and level.upper() != "ALL":
            target = level.upper()
            items = [item for item in items if item["level"] == target]
        return items[-limit:]

    def clear(self) -> None:
        self._records.clear()


log_buffer = RingBufferHandler(max_records=600)


def setup_logging(level: str = "INFO") -> None:
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    root = logging.getLogger()
    root.setLevel(numeric_level)

    # Clear existing handlers to avoid duplicate output when reconfigured
    for h in list(root.handlers):
        root.removeHandler(h)

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setLevel(numeric_level)
    stream_handler.setFormatter(
        logging.Formatter(
            fmt="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
    )
    root.addHandler(stream_handler)

    log_buffer.setLevel(numeric_level)
    log_buffer.setFormatter(logging.Formatter("%(message)s"))
    root.addHandler(log_buffer)

    # Reduce noisy third-party loggers (Telethon internal socket churn is handled cleanly by app.fast_telethon)
    logging.getLogger("telethon").setLevel(logging.CRITICAL)
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    logging.getLogger("aiohttp").setLevel(logging.WARNING)
