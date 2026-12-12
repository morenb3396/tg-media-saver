from __future__ import annotations

import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import aiosqlite

from app.models import DownloadTask, TaskSource, TaskStatus, now_iso

logger = logging.getLogger(__name__)


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    status TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    source_label TEXT NOT NULL DEFAULT '',
    dedup_key TEXT NOT NULL DEFAULT '',
    caption TEXT NOT NULL DEFAULT '',
    url TEXT NOT NULL DEFAULT '',
    tg_chat_id INTEGER,
    tg_message_ids_json TEXT NOT NULL DEFAULT '[]',
    status_message_id INTEGER,
    total_items INTEGER NOT NULL DEFAULT 1,
    completed_items INTEGER NOT NULL DEFAULT 0,
    downloaded_bytes INTEGER NOT NULL DEFAULT 0,
    total_bytes INTEGER NOT NULL DEFAULT 0,
    saved_files_json TEXT NOT NULL DEFAULT '[]',
    error_message TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    finished_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_tasks_created_at ON tasks(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_tasks_source ON tasks(source);
CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);
CREATE INDEX IF NOT EXISTS idx_tasks_dedup_key ON tasks(dedup_key);

CREATE TABLE IF NOT EXISTS dedup_records (
    dedup_key TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    task_id TEXT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    saved_files_json TEXT NOT NULL DEFAULT '[]',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


class Database:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._conn: Optional[aiosqlite.Connection] = None

    async def connect(self) -> None:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(str(self.db_path))
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode=WAL;")
        await self._conn.execute("PRAGMA synchronous=NORMAL;")
        await self._conn.executescript(SCHEMA_SQL)
        await self._conn.commit()
        logger.info("SQLite 数据库已初始化: %s", self.db_path)

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("Database is not connected")
        return self._conn

    async def mark_interrupted_tasks(self) -> List[DownloadTask]:
        cur_sel = await self.conn.execute(
            "SELECT * FROM tasks WHERE status IN (?, ?)",
            (TaskStatus.QUEUED.value, TaskStatus.DOWNLOADING.value),
        )
        rows = await cur_sel.fetchall()
        if not rows:
            return []

        now = now_iso()
        await self.conn.execute(
            """
            UPDATE tasks
            SET status = ?, error_message = ?, updated_at = ?, finished_at = ?
            WHERE status IN (?, ?)
            """,
            (
                TaskStatus.CANCELLED.value,
                "服务重启导致任务中断，可点击重试",
                now,
                now,
                TaskStatus.QUEUED.value,
                TaskStatus.DOWNLOADING.value,
            ),
        )
        await self.conn.commit()

        tasks: List[DownloadTask] = []
        for row in rows:
            t = self._row_to_task(row)
            t.status = TaskStatus.CANCELLED
            t.error_message = "服务重启导致任务中断，可点击重试"
            t.speed_bps = 0.0
            t.updated_at = now
            t.finished_at = now
            tasks.append(t)
        return tasks

    async def upsert_task(self, task: DownloadTask) -> None:
        task.updated_at = now_iso()
        await self.conn.execute(
            """
            INSERT INTO tasks (
                id, source, status, title, source_label, dedup_key, caption, url,
                tg_chat_id, tg_message_ids_json, status_message_id,
                total_items, completed_items, downloaded_bytes, total_bytes,
                saved_files_json, error_message, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                status = excluded.status,
                title = excluded.title,
                source_label = excluded.source_label,
                dedup_key = excluded.dedup_key,
                caption = excluded.caption,
                url = excluded.url,
                tg_chat_id = excluded.tg_chat_id,
                tg_message_ids_json = excluded.tg_message_ids_json,
                status_message_id = excluded.status_message_id,
                total_items = excluded.total_items,
                completed_items = excluded.completed_items,
                downloaded_bytes = excluded.downloaded_bytes,
                total_bytes = excluded.total_bytes,
                saved_files_json = excluded.saved_files_json,
                error_message = excluded.error_message,
                updated_at = excluded.updated_at,
                finished_at = excluded.finished_at
            """,
            (
                task.id,
                task.source.value,
                task.status.value,
                task.title,
                task.source_label,
                task.dedup_key,
                task.caption,
                task.url,
                task.tg_chat_id,
                json.dumps(task.tg_message_ids, ensure_ascii=False),
                task.status_message_id,
                task.total_items,
                task.completed_items,
                task.downloaded_bytes,
                task.total_bytes,
                json.dumps(task.saved_files, ensure_ascii=False),
                task.error_message,
                task.created_at,
                task.updated_at,
                task.finished_at,
            ),
        )
        await self.conn.commit()

    async def get_task(self, task_id: str) -> Optional[DownloadTask]:
        cur = await self.conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,))
        row = await cur.fetchone()
        return self._row_to_task(row) if row else None

    async def delete_task(self, task_id: str) -> bool:
        cur = await self.conn.execute("DELETE FROM tasks WHERE id = ?", (task_id,))
        await self.conn.commit()
        return (cur.rowcount or 0) > 0

    async def record_dedup(
        self,
        dedup_key: str,
        source: TaskSource,
        task_id: str,
        title: str,
        saved_files: List[str],
    ) -> None:
        if not dedup_key or not saved_files:
            return
        now = now_iso()
        await self.conn.execute(
            """
            INSERT INTO dedup_records (
                dedup_key, source, task_id, title, saved_files_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(dedup_key) DO UPDATE SET
                task_id = excluded.task_id,
                title = excluded.title,
                saved_files_json = excluded.saved_files_json,
                updated_at = excluded.updated_at
            """,
            (
                dedup_key,
                source.value,
                task_id,
                title,
                json.dumps(saved_files, ensure_ascii=False),
                now,
                now,
            ),
        )
        await self.conn.commit()

    async def find_existing_files(
        self, dedup_key: str, download_dir: Path
    ) -> Optional[List[str]]:
        """
        Smart deduplication:
        Returns existing relative paths ONLY IF the dedup record exists AND all recorded
        files are still present on disk. If any file was deleted from NAS, returns None.
        """
        if not dedup_key:
            return None
        cur = await self.conn.execute(
            "SELECT saved_files_json FROM dedup_records WHERE dedup_key = ?",
            (dedup_key,),
        )
        row = await cur.fetchone()
        if not row:
            return None

        try:
            saved_files: List[str] = json.loads(row["saved_files_json"] or "[]")
        except json.JSONDecodeError:
            return None

        if not saved_files:
            return None

        if all((download_dir / rel_path).is_file() for rel_path in saved_files):
            return saved_files
        return None

    async def list_tasks(
        self,
        source: Optional[str] = None,
        status: Optional[str] = None,
        query: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> Tuple[List[DownloadTask], int]:
        where_clauses: List[str] = []
        params: List[Any] = []

        if source and source != "all":
            where_clauses.append("source = ?")
            params.append(source)
        if status and status != "all":
            where_clauses.append("status = ?")
            params.append(status)
        if query and query.strip():
            like = f"%{query.strip()}%"
            where_clauses.append(
                "(title LIKE ? OR source_label LIKE ? OR caption LIKE ? OR url LIKE ? OR saved_files_json LIKE ?)"
            )
            params.extend([like, like, like, like, like])

        where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""

        count_cur = await self.conn.execute(
            f"SELECT COUNT(*) AS cnt FROM tasks {where_sql}", tuple(params)
        )
        count_row = await count_cur.fetchone()
        total = int(count_row["cnt"]) if count_row else 0

        cur = await self.conn.execute(
            f"""
            SELECT * FROM tasks
            {where_sql}
            ORDER BY created_at DESC, rowid DESC
            LIMIT ? OFFSET ?
            """,
            tuple(params + [limit, offset]),
        )
        rows = await cur.fetchall()
        return [self._row_to_task(row) for row in rows], total

    async def get_stats(self) -> Dict[str, Any]:
        today_prefix = datetime.now().strftime("%Y-%m-%d") + "%"

        cur = await self.conn.execute(
            """
            SELECT
                COUNT(*) AS total_tasks,
                SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed_tasks,
                SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_tasks,
                SUM(CASE WHEN status = 'skipped' THEN 1 ELSE 0 END) AS skipped_tasks,
                SUM(CASE WHEN source = 'telegram' AND status = 'completed' THEN 1 ELSE 0 END) AS telegram_completed,
                SUM(CASE WHEN source = 'twitter' AND status = 'completed' THEN 1 ELSE 0 END) AS twitter_completed,
                SUM(CASE WHEN status = 'completed' THEN downloaded_bytes ELSE 0 END) AS total_bytes,
                SUM(CASE WHEN status = 'completed' AND created_at LIKE ? THEN 1 ELSE 0 END) AS today_completed
            FROM tasks
            """,
            (today_prefix,),
        )
        row = await cur.fetchone()
        if not row:
            return {
                "total_tasks": 0,
                "completed_tasks": 0,
                "failed_tasks": 0,
                "skipped_tasks": 0,
                "telegram_completed": 0,
                "twitter_completed": 0,
                "total_bytes": 0,
                "today_completed": 0,
            }
        return {
            "total_tasks": int(row["total_tasks"] or 0),
            "completed_tasks": int(row["completed_tasks"] or 0),
            "failed_tasks": int(row["failed_tasks"] or 0),
            "skipped_tasks": int(row["skipped_tasks"] or 0),
            "telegram_completed": int(row["telegram_completed"] or 0),
            "twitter_completed": int(row["twitter_completed"] or 0),
            "total_bytes": int(row["total_bytes"] or 0),
            "today_completed": int(row["today_completed"] or 0),
        }

    @staticmethod
    def _row_to_task(row: aiosqlite.Row) -> DownloadTask:
        def _load_list(raw: str) -> List[Any]:
            try:
                val = json.loads(raw or "[]")
                return val if isinstance(val, list) else []
            except json.JSONDecodeError:
                return []

        return DownloadTask(
            id=row["id"],
            source=TaskSource(row["source"]),
            status=TaskStatus(row["status"]),
            title=row["title"] or "",
            source_label=row["source_label"] or "",
            dedup_key=row["dedup_key"] or "",
            caption=row["caption"] or "",
            url=row["url"] or "",
            tg_chat_id=row["tg_chat_id"],
            tg_message_ids=_load_list(row["tg_message_ids_json"]),
            status_message_id=row["status_message_id"],
            total_items=int(row["total_items"] or 1),
            completed_items=int(row["completed_items"] or 0),
            downloaded_bytes=int(row["downloaded_bytes"] or 0),
            total_bytes=int(row["total_bytes"] or 0),
            saved_files=_load_list(row["saved_files_json"]),
            error_message=row["error_message"] or "",
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            finished_at=row["finished_at"],
        )
