from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path

from app.config import Settings
from app.database import Database
from app.models import DownloadTask, TaskSource, TaskStatus
from app.task_manager import TaskManager


class TestDatabaseAndTaskManager(unittest.TestCase):
    def test_smart_dedup_and_history(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                dl_dir = base / "downloads"
                dl_dir.mkdir(parents=True)
                db = Database(base / "saver.db")
                await db.connect()

                try:
                    # Save a file on disk
                    rel = "twitter/2026-12/20261205_120000_user_1001.mp4"
                    full = dl_dir / rel
                    full.parent.mkdir(parents=True, exist_ok=True)
                    full.write_bytes(b"fake-video-data")

                    t = DownloadTask(
                        id="task001",
                        source=TaskSource.TWITTER,
                        status=TaskStatus.COMPLETED,
                        title="@user 推文 (1001)",
                        source_label="user",
                        dedup_key="tw:1001",
                        url="https://x.com/user/status/1001",
                        downloaded_bytes=15,
                        total_bytes=15,
                        saved_files=[rel],
                    )
                    await db.upsert_task(t)
                    await db.record_dedup("tw:1001", TaskSource.TWITTER, t.id, t.title, [rel])

                    # 1. File exists on NAS -> smart dedup returns existing path
                    found = await db.find_existing_files("tw:1001", dl_dir)
                    self.assertEqual(found, [rel])

                    # 2. User deletes file from NAS -> smart dedup returns None (re-download)
                    full.unlink()
                    found_after_delete = await db.find_existing_files("tw:1001", dl_dir)
                    self.assertIsNone(found_after_delete)

                    # 3. Search history
                    items, total = await db.list_tasks(source="twitter", query="1001")
                    self.assertEqual(total, 1)
                    self.assertEqual(items[0].id, "task001")

                    # 4. Stats
                    stats = await db.get_stats()
                    self.assertEqual(stats["completed_tasks"], 1)
                    self.assertEqual(stats["twitter_completed"], 1)
                    self.assertEqual(stats["total_bytes"], 15)
                finally:
                    await db.close()

        asyncio.run(_run())

    def test_task_manager_cancel_and_retry(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                settings = Settings(
                    download_dir=base / "downloads",
                    data_dir=base / "data",
                    cookies_file=base / "data" / "cookies.txt",
                    max_concurrent_twitter=1,
                )
                settings.ensure_directories()
                db = Database(settings.db_path)
                await db.connect()

                try:
                    tm = TaskManager(settings, db)
                    attempts = {"count": 0}
                    started = asyncio.Event()
                    seen_statuses = []

                    async def listener(t, force):
                        seen_statuses.append((t.status, force))

                    tm.add_status_listener(listener)

                    async def fake_executor(task, cancel_event, notifier):
                        attempts["count"] += 1
                        started.set()
                        if attempts["count"] == 1:
                            # Wait to be cancelled on first attempt
                            while not cancel_event.is_set():
                                await asyncio.sleep(0.05)
                        else:
                            task.saved_files = ["twitter/2026-12/ok.mp4"]
                            task.downloaded_bytes = 1024

                    tm.register_executor(TaskSource.TWITTER, fake_executor)

                    task = DownloadTask(
                        id=tm.new_task_id(),
                        source=TaskSource.TWITTER,
                        title="@demo 推文",
                        url="https://x.com/demo/status/999",
                    )
                    await tm.submit(task)
                    await asyncio.wait_for(started.wait(), timeout=2.0)

                    # Cancel active task -> must immediately emit forced CANCELLED notification
                    ok = await tm.cancel(task.id)
                    self.assertTrue(ok)
                    self.assertIn((TaskStatus.CANCELLED, True), seen_statuses)
                    await asyncio.sleep(0.15)
                    stored = await db.get_task(task.id)
                    self.assertIsNotNone(stored)
                    self.assertEqual(stored.status, TaskStatus.CANCELLED)

                    # Retry cancelled task
                    started.clear()
                    retried = await tm.retry(task.id)
                    self.assertIsNotNone(retried)
                    await asyncio.wait_for(started.wait(), timeout=2.0)
                    await asyncio.sleep(0.15)

                    stored2 = await db.get_task(task.id)
                    self.assertEqual(stored2.status, TaskStatus.COMPLETED)
                    self.assertEqual(stored2.saved_files, ["twitter/2026-12/ok.mp4"])
                finally:
                    await db.close()

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
