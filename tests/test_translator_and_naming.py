from __future__ import annotations

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telethon.tl.types import DocumentAttributeFilename

from app.config import Settings
from app.database import Database
from app.models import DownloadTask, TaskSource
from app.tg_downloader import TelegramDownloader, get_tg_original_filename_stem
from app.translator import (
    build_translated_caption_stem,
    clean_caption_for_naming,
    needs_chinese_translation,
    sanitize_caption_filename,
)
from app.twitter_downloader import TwitterDownloader


class TestTranslatorAndNaming(unittest.TestCase):
    def test_clean_caption_for_naming(self) -> None:
        self.assertEqual(
            clean_caption_for_naming("Check this out! https://t.co/abc123\nNew video"),
            "Check this out! New video",
        )
        self.assertEqual(clean_caption_for_naming("https://x.com/user/status/123"), "")
        self.assertEqual(clean_caption_for_naming("   ...!!!   "), "")

    def test_language_detection(self) -> None:
        # Foreign languages -> should translate
        self.assertTrue(needs_chinese_translation("Starship flight telemetry capture"))
        self.assertTrue(needs_chinese_translation("新作アニメーション動画を公開しました"))
        self.assertTrue(needs_chinese_translation("오늘의 멋진 영상입니다"))
        self.assertTrue(needs_chinese_translation("Красивый закат над океаном"))

        # Chinese (including common English tech tags) -> should NOT translate
        self.assertFalse(needs_chinese_translation("去码头整点涩涩！！"))
        self.assertFalse(needs_chinese_translation("#绝区零 4K HDR 演示视频"))
        self.assertFalse(needs_chinese_translation("今天去吃了 KFC 炸鸡真香"))
        self.assertFalse(needs_chinese_translation("1234567890"))

    def test_sanitize_caption_filename(self) -> None:
        self.assertEqual(sanitize_caption_filename('测试/标题:A*B?"<>|'), "测试 标题 A B")
        self.assertEqual(sanitize_caption_filename("CON"), "CON_media")
        long_zh = "汉" * 100
        cleaned = sanitize_caption_filename(long_zh, max_len=60, max_utf8_bytes=180)
        self.assertLessEqual(len(cleaned), 60)
        self.assertLessEqual(len(cleaned.encode("utf-8")), 180)

    def test_build_translated_caption_stem(self) -> None:
        async def _run() -> None:
            with patch(
                "app.translator.translate_to_zh",
                new=AsyncMock(return_value="星舰飞行遥测画面"),
            ) as mock_tr:
                stem = await build_translated_caption_stem(
                    "Starship flight telemetry capture https://t.co/xyz"
                )
                self.assertEqual(stem, "星舰飞行遥测画面")
                mock_tr.assert_awaited_once()

            # Chinese text should bypass translation completely
            with patch(
                "app.translator.translate_to_zh",
                new=AsyncMock(return_value="不应调用"),
            ) as mock_tr2:
                stem2 = await build_translated_caption_stem("绝区零 4K 超清动画")
                self.assertEqual(stem2, "绝区零 4K 超清动画")
                mock_tr2.assert_not_awaited()

        asyncio.run(_run())

    def test_tg_original_filename_stem(self) -> None:
        doc = SimpleNamespace(
            attributes=[DocumentAttributeFilename(file_name="Episode_01_4K:Final.mp4")]
        )
        msg = SimpleNamespace(document=doc)
        self.assertEqual(get_tg_original_filename_stem(msg), "Episode_01_4K Final")

        no_name_msg = SimpleNamespace(document=SimpleNamespace(attributes=[]))
        self.assertEqual(get_tg_original_filename_stem(no_name_msg), "")

    def test_tg_downloader_naming_priority(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                settings = Settings(
                    download_dir=base / "downloads",
                    data_dir=base / "data",
                    tg_download_workers=1,
                )
                settings.ensure_directories()
                db = Database(settings.db_path)
                await db.connect()

                class FakeClient:
                    def __init__(self, msgs):
                        self._msgs = msgs

                    async def get_messages(self, chat_id, ids):
                        return self._msgs

                    async def download_media(self, msg, file, progress_callback=None):
                        p = Path(file)
                        p.write_bytes(b"fake-video-bytes")
                        return str(p)

                async def noop_notify(task, force=False):
                    pass

                # Case 1: Foreign caption -> auto-translated Chinese filename
                msg_en = SimpleNamespace(
                    id=1,
                    chat_id=100,
                    raw_text="Sunset over Mount Fuji",
                    photo=None,
                    video=True,
                    gif=None,
                    document=SimpleNamespace(
                        id=1001,
                        size=16,
                        mime_type="video/mp4",
                        attributes=[DocumentAttributeFilename(file_name="orig_fuji.mp4")],
                    ),
                    fwd_from=None,
                )
                dl1 = TelegramDownloader(settings, db, FakeClient([msg_en]))
                task1 = DownloadTask(
                    id="t1",
                    source=TaskSource.TELEGRAM,
                    tg_chat_id=100,
                    tg_message_ids=[1],
                    source_label="chan",
                )
                with patch(
                    "app.translator.translate_to_zh",
                    new=AsyncMock(return_value="富士山日落"),
                ):
                    await dl1.execute(task1, asyncio.Event(), noop_notify)
                self.assertEqual(len(task1.saved_files), 1)
                self.assertTrue(task1.saved_files[0].endswith("/富士山日落.mp4"))

                # Case 2: No caption + has original filename -> named by original filename
                msg_file = SimpleNamespace(
                    id=2,
                    chat_id=100,
                    raw_text="",
                    photo=None,
                    video=True,
                    gif=None,
                    document=SimpleNamespace(
                        id=1002,
                        size=16,
                        mime_type="video/mp4",
                        attributes=[DocumentAttributeFilename(file_name="MyClip_2026.mp4")],
                    ),
                    fwd_from=None,
                )
                dl2 = TelegramDownloader(settings, db, FakeClient([msg_file]))
                task2 = DownloadTask(
                    id="t2",
                    source=TaskSource.TELEGRAM,
                    tg_chat_id=100,
                    tg_message_ids=[2],
                    source_label="chan",
                )
                await dl2.execute(task2, asyncio.Event(), noop_notify)
                self.assertTrue(task2.saved_files[0].endswith("/MyClip_2026.mp4"))

                # Case 3: No caption + no original filename -> fallback timestamp_source_id
                msg_bare = SimpleNamespace(
                    id=3,
                    chat_id=100,
                    raw_text="",
                    photo=SimpleNamespace(id=998877, sizes=[]),
                    video=None,
                    gif=None,
                    document=None,
                    fwd_from=None,
                )
                dl3 = TelegramDownloader(settings, db, FakeClient([msg_bare]))
                task3 = DownloadTask(
                    id="t3",
                    source=TaskSource.TELEGRAM,
                    tg_chat_id=100,
                    tg_message_ids=[3],
                    source_label="chan",
                )
                await dl3.execute(task3, asyncio.Event(), noop_notify)
                self.assertIn("_chan_998877.jpg", task3.saved_files[0])

                await db.close()

        asyncio.run(_run())

    def test_twitter_downloader_naming_and_metadata(self) -> None:
        async def _run() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                settings = Settings(
                    download_dir=base / "downloads",
                    data_dir=base / "data",
                )
                settings.ensure_directories()
                db = Database(settings.db_path)
                await db.connect()

                # Verify staging metadata extractor for gallery-dl JSON
                meta_dir = base / "meta_test"
                meta_dir.mkdir()
                (meta_dir / "123_1.jpg.json").write_text(
                    json.dumps(
                        {
                            "author": {"name": "pixiv_artist"},
                            "content": "新作イラスト描きました！ https://t.co/abc",
                        }
                    ),
                    encoding="utf-8",
                )
                author, text = TwitterDownloader._extract_staging_metadata(meta_dir)
                self.assertEqual(author, "pixiv_artist")
                self.assertIn("新作イラスト", text)

                # Verify end-to-end Twitter caption translation naming (multi-image)
                dl = TwitterDownloader(settings, db)

                async def fake_fx(task, tweet_id, staging_dir, cancel_event, notifier):
                    f1 = staging_dir / "item_01.jpg"
                    f2 = staging_dir / "item_02.jpg"
                    f1.write_bytes(b"img1")
                    f2.write_bytes(b"img2")
                    return [f1, f2], "SpaceX", "Starship launch from Boca Chica https://t.co/xyz"

                task = DownloadTask(
                    id="tw1",
                    source=TaskSource.TWITTER,
                    url="https://x.com/SpaceX/status/189381726354",
                )

                async def noop_notify(t, force=False):
                    pass

                with patch.object(dl, "_try_fxtwitter", side_effect=fake_fx), patch(
                    "app.translator.translate_to_zh",
                    new=AsyncMock(return_value="星舰从博卡奇卡发射"),
                ):
                    await dl.execute(task, asyncio.Event(), noop_notify)

                self.assertEqual(len(task.saved_files), 2)
                self.assertTrue(task.saved_files[0].endswith("/星舰从博卡奇卡发射_1.jpg"))
                self.assertTrue(task.saved_files[1].endswith("/星舰从博卡奇卡发射_2.jpg"))
                self.assertIn("星舰从博卡奇卡发射", task.title)

                await db.close()

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
