from __future__ import annotations

import tempfile
import unittest
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi.testclient import TestClient

from app.config import Settings
from app.database import Database
from app.models import DownloadTask, TaskSource, TaskStatus
from app.task_manager import TaskManager
from app.web import create_web_app


class TestWebDashboard(unittest.TestCase):
    def test_web_endpoints(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            settings = Settings(
                download_dir=base / "downloads",
                data_dir=base / "data",
                cookies_file=base / "data" / "cookies.txt",
                allowed_user_ids={12345},
            )
            settings.ensure_directories()
            db = Database(settings.db_path)
            tm = TaskManager(settings, db)

            reconnected = {"count": 0}

            async def fake_reconnect():
                reconnected["count"] += 1
                return {
                    "connected": True,
                    "username": "updated_bot",
                    "bot_id": 1000,
                    "allowed_users_count": len(settings.allowed_user_ids),
                    "error": "",
                }

            app = create_web_app(
                settings=settings,
                db=db,
                task_manager=tm,
                bot_status_provider=lambda: {
                    "connected": True,
                    "username": "demo_nas_bot",
                    "bot_id": 999,
                    "allowed_users_count": len(settings.allowed_user_ids),
                    "error": "",
                },
                bot_reconnect_handler=fake_reconnect,
            )

            @asynccontextmanager
            async def lifespan(_app):
                await db.connect()
                await db.upsert_task(
                    DownloadTask(
                        id="webtask01",
                        source=TaskSource.TELEGRAM,
                        status=TaskStatus.COMPLETED,
                        title="测试频道 视频",
                        source_label="测试频道",
                        saved_files=["telegram/2026-12/sample.mp4"],
                        downloaded_bytes=2048,
                    )
                )
                try:
                    yield
                finally:
                    await db.close()

            app.router.lifespan_context = lifespan

            with TestClient(app) as client:
                # Index HTML renders cleanly without emojis
                res = client.get("/")
                self.assertEqual(res.status_code, 200)
                self.assertIn("Media Saver", res.text)

                # Settings read & live save + reconnect
                get_cfg = client.get("/api/settings")
                self.assertEqual(get_cfg.status_code, 200)
                put_cfg = client.put(
                    "/api/settings",
                    json={
                        "tg_api_id": "23456789",
                        "tg_api_hash": "abcdef1234567890abcdef1234567890",
                        "tg_bot_token": "999999:test_token",
                        "allowed_user_ids": "12345,67890",
                        "download_dir": str(base / "downloads"),
                        "proxy_url": "http://127.0.0.1:7890",
                        "max_concurrent_tg": 3,
                        "max_concurrent_twitter": 4,
                    },
                )
                self.assertEqual(put_cfg.status_code, 200)
                self.assertEqual(reconnected["count"], 1)
                self.assertTrue(settings.config_file.is_file())
                self.assertEqual(settings.tg_api_id, 23456789)
                self.assertEqual(settings.allowed_user_ids, {12345, 67890})
                self.assertEqual(settings.proxy_url, "http://127.0.0.1:7890")

                # Updating non-credential settings while connected must NOT trigger reconnect
                put_tuning = client.put(
                    "/api/settings",
                    json={
                        "tg_api_id": "23456789",
                        "tg_api_hash": "abcdef1234567890abcdef1234567890",
                        "tg_bot_token": "999999:test_token",
                        "allowed_user_ids": "12345,67890",
                        "download_dir": str(base / "downloads"),
                        "proxy_url": "http://127.0.0.1:7890",
                        "max_concurrent_tg": 2,
                        "max_concurrent_twitter": 3,
                        "tg_download_workers": 6,
                    },
                )
                self.assertEqual(put_tuning.status_code, 200)
                self.assertEqual(reconnected["count"], 1)
                self.assertEqual(settings.tg_download_workers, 6)

                # Overview endpoint
                ov = client.get("/api/overview").json()
                self.assertTrue(ov["bot"]["connected"])
                self.assertEqual(ov["bot"]["username"], "demo_nas_bot")
                self.assertFalse(ov["cookie"]["exists"])

                # Save cookies via Web API
                cookie_text = (
                    "# Netscape HTTP Cookie File\n"
                    ".x.com\tTRUE\t/\tTRUE\t1800000000\tauth_token\tsecret123\n"
                    ".x.com\tTRUE\t/\tTRUE\t1800000000\tct0\ttoken456\n"
                )
                put_res = client.put("/api/cookies", json={"content": cookie_text})
                self.assertEqual(put_res.status_code, 200)
                self.assertTrue(put_res.json()["info"]["valid"])

                get_cookie = client.get("/api/cookies").json()
                self.assertIn("auth_token", get_cookie["content"])

                # Query & delete seeded task
                tasks_res = client.get("/api/tasks?source=telegram&q=测试频道").json()
                self.assertEqual(tasks_res["total"], 1)
                self.assertEqual(tasks_res["items"][0]["id"], "webtask01")

                del_res = client.delete("/api/tasks/webtask01")
                self.assertEqual(del_res.status_code, 200)

                tasks_after = client.get("/api/tasks").json()
                self.assertEqual(tasks_after["total"], 0)

                # Delete cookies
                del_cookie = client.delete("/api/cookies")
                self.assertEqual(del_cookie.status_code, 200)
                self.assertFalse(del_cookie.json()["info"]["exists"])

                # Logs endpoint
                logs_res = client.get("/api/logs")
                self.assertEqual(logs_res.status_code, 200)
                self.assertIn("items", logs_res.json())


if __name__ == "__main__":
    unittest.main()
