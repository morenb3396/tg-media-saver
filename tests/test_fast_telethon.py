from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from app.fast_telethon import (
    CHUNK_SIZE,
    checkpoint_path_for,
    choose_worker_count,
    fast_download_document,
    sender_pool,
    _save_checkpoint,
)


class TestFastTelethon(unittest.TestCase):
    def test_choose_worker_count(self) -> None:
        self.assertEqual(choose_worker_count(500 * 1024, 8), 1)
        self.assertEqual(choose_worker_count(2 * 1024 * 1024, 8), 3)
        self.assertEqual(choose_worker_count(10 * 1024 * 1024, 8), 5)
        self.assertEqual(choose_worker_count(50 * 1024 * 1024, 8), 8)
        self.assertEqual(choose_worker_count(50 * 1024 * 1024, 1), 1)

    def test_parallel_chunk_reassembly_integrity(self) -> None:
        async def _run() -> None:
            # 2.3 MB deterministic payload spanning 5 chunks (4 full + 1 tail)
            payload = os.urandom(int(2.3 * 1024 * 1024))

            class FakeSender:
                def __init__(self, delay: float) -> None:
                    self.delay = delay
                    self.disconnected = False

                def is_connected(self) -> bool:
                    return not self.disconnected

                def send(self, req):
                    fut = asyncio.get_running_loop().create_future()

                    async def _respond() -> None:
                        await asyncio.sleep(self.delay)
                        chunk = payload[req.offset : req.offset + req.limit]
                        if not fut.done():
                            fut.set_result(SimpleNamespace(bytes=chunk))

                    asyncio.create_task(_respond())
                    return fut

                async def disconnect(self) -> None:
                    self.disconnected = True

            fake_senders = [FakeSender(0.03), FakeSender(0.01), FakeSender(0.02)]

            async def fake_create_senders(client, dc_id, count, cancel_event):
                return fake_senders

            fake_doc = SimpleNamespace(
                id=999,
                access_hash=12345,
                file_reference=b"ref",
                dc_id=5,
                size=len(payload),
            )
            fake_msg = SimpleNamespace(id=1, chat_id=2, document=fake_doc)
            fake_client = SimpleNamespace(session=SimpleNamespace(dc_id=5))

            progress_events = []

            with tempfile.TemporaryDirectory() as tmp:
                dest = Path(tmp) / "video.part"
                cancel_ev = asyncio.Event()

                with patch("app.fast_telethon._create_dc_senders", side_effect=fake_create_senders):
                    ok = await fast_download_document(
                        fake_client,
                        fake_msg,
                        dest,
                        max_workers=8,
                        cancel_event=cancel_ev,
                        progress_callback=lambda r, t: progress_events.append((r, t)),
                    )

                self.assertTrue(ok)
                self.assertEqual(dest.read_bytes(), payload)
                # Clean senders are kept warm in pool until client stops
                self.assertTrue(all(not s.disconnected for s in fake_senders))
                await sender_pool.clear_client(fake_client)
                self.assertTrue(all(s.disconnected for s in fake_senders))
                self.assertEqual(progress_events[-1], (len(payload), len(payload)))
                self.assertGreaterEqual(len(progress_events), len(payload) // CHUNK_SIZE)

        asyncio.run(_run())

    def test_midstream_disconnect_self_heals_without_losing_data(self) -> None:
        async def _run() -> None:
            payload = os.urandom(int(4.4 * 1024 * 1024))
            reconnect_calls = {"count": 0}

            class FlakySender:
                def __init__(self, fail_once: bool) -> None:
                    self.fail_once = fail_once
                    self.disconnected = False

                def is_connected(self) -> bool:
                    return not self.disconnected

                def send(self, req):
                    fut = asyncio.get_running_loop().create_future()

                    async def _respond() -> None:
                        await asyncio.sleep(0.01)
                        if self.fail_once:
                            self.fail_once = False
                            self.disconnected = True
                            if not fut.done():
                                fut.set_exception(ConnectionError("Server closed the connection"))
                            return
                        chunk = payload[req.offset : req.offset + req.limit]
                        if not fut.done():
                            fut.set_result(SimpleNamespace(bytes=chunk))

                    asyncio.create_task(_respond())
                    return fut

                async def disconnect(self) -> None:
                    self.disconnected = True

            initial_senders = [FlakySender(fail_once=True), FlakySender(fail_once=False)]

            async def fake_create_senders(client, dc_id, count, cancel_event):
                return initial_senders

            async def fake_connect_single(client, dc_id):
                reconnect_calls["count"] += 1
                return FlakySender(fail_once=False)

            fake_doc = SimpleNamespace(
                id=1000,
                access_hash=54321,
                file_reference=b"ref2",
                dc_id=5,
                size=len(payload),
            )
            fake_msg = SimpleNamespace(id=10, chat_id=20, document=fake_doc)
            fake_client = SimpleNamespace(session=SimpleNamespace(dc_id=5))

            with tempfile.TemporaryDirectory() as tmp:
                dest = Path(tmp) / "healed.part"
                cancel_ev = asyncio.Event()

                with patch("app.fast_telethon._create_dc_senders", side_effect=fake_create_senders), patch(
                    "app.fast_telethon._connect_single_sender", side_effect=fake_connect_single
                ):
                    ok = await fast_download_document(
                        fake_client,
                        fake_msg,
                        dest,
                        max_workers=6,
                        cancel_event=cancel_ev,
                        progress_callback=lambda r, t: None,
                    )

                self.assertTrue(ok)
                self.assertEqual(dest.read_bytes(), payload)
                self.assertGreaterEqual(reconnect_calls["count"], 1)
                await sender_pool.clear_client(fake_client)

        asyncio.run(_run())

    def test_tail_chunk_rescued_by_idle_healthy_worker(self) -> None:
        """Regression test for getting stuck at 99.x% when the last in-flight chunk fails after queue drains."""
        async def _run() -> None:
            payload = os.urandom(int(3.2 * 1024 * 1024))  # 4 chunks

            class TailStragglerSender:
                def __init__(self, fail_last: bool) -> None:
                    self.fail_last = fail_last
                    self.disconnected = False

                def is_connected(self) -> bool:
                    return not self.disconnected

                def send(self, req):
                    fut = asyncio.get_running_loop().create_future()

                    async def _respond() -> None:
                        if self.fail_last and req.offset >= 2 * CHUNK_SIZE:
                            # Sleep longer so fast workers drain the queue completely first, then fail!
                            await asyncio.sleep(0.08)
                            self.disconnected = True
                            if not fut.done():
                                fut.set_exception(asyncio.TimeoutError("tail hang"))
                            return
                        await asyncio.sleep(0.005)
                        chunk = payload[req.offset : req.offset + req.limit]
                        if not fut.done():
                            fut.set_result(SimpleNamespace(bytes=chunk))

                    asyncio.create_task(_respond())
                    return fut

                async def disconnect(self) -> None:
                    self.disconnected = True

            # Slot 0 hangs and dies on tail chunk (and reconnect also fails);
            # Slot 1 MUST stay alive after queue drains and rescue the retried tail chunk!
            senders = [TailStragglerSender(fail_last=True), TailStragglerSender(fail_last=False)]

            async def fake_create(client, dc_id, count, cancel_event):
                return senders

            async def fake_reconnect_fail(client, dc_id):
                raise ConnectionError("slot 0 permanently down")

            fake_doc = SimpleNamespace(
                id=1001, access_hash=999, file_reference=b"ref3", dc_id=5, size=len(payload)
            )
            fake_msg = SimpleNamespace(id=11, chat_id=21, document=fake_doc)
            fake_client = SimpleNamespace(session=SimpleNamespace(dc_id=5))

            with tempfile.TemporaryDirectory() as tmp:
                dest = Path(tmp) / "tail.part"
                with patch("app.fast_telethon._create_dc_senders", side_effect=fake_create), patch(
                    "app.fast_telethon._connect_single_sender", side_effect=fake_reconnect_fail
                ):
                    ok = await asyncio.wait_for(
                        fast_download_document(
                            fake_client,
                            fake_msg,
                            dest,
                            max_workers=4,
                            cancel_event=asyncio.Event(),
                            progress_callback=lambda r, t: None,
                        ),
                        timeout=5.0,
                    )
                self.assertTrue(ok)
                self.assertEqual(dest.read_bytes(), payload)
                await sender_pool.clear_client(fake_client)

        asyncio.run(_run())

    def test_checkpoint_resume_skips_completed_chunks(self) -> None:
        """Verify interrupted large downloads resume from .part.json and only fetch missing chunks."""
        async def _run() -> None:
            payload = os.urandom(int(2.2 * 1024 * 1024))  # 5 chunks of 512KB
            requested_offsets = []

            class RecordingSender:
                def __init__(self) -> None:
                    self.disconnected = False

                def is_connected(self) -> bool:
                    return not self.disconnected

                def send(self, req):
                    requested_offsets.append(req.offset)
                    fut = asyncio.get_running_loop().create_future()
                    chunk = payload[req.offset : req.offset + req.limit]
                    fut.set_result(SimpleNamespace(bytes=chunk))
                    return fut

                async def disconnect(self) -> None:
                    self.disconnected = True

            senders = [RecordingSender(), RecordingSender()]

            async def fake_create(client, dc_id, count, cancel_event):
                return senders

            fake_doc = SimpleNamespace(
                id=2026, access_hash=111, file_reference=b"ref4", dc_id=5, size=len(payload)
            )
            fake_msg = SimpleNamespace(id=12, chat_id=22, document=fake_doc)
            fake_client = SimpleNamespace(session=SimpleNamespace(dc_id=5))

            with tempfile.TemporaryDirectory() as tmp:
                dest = Path(tmp) / "tg_doc_2026.part"
                # Pre-populate first 3 chunks (0, 512KB, 1MB) as if previously interrupted
                pre_offsets = {0, CHUNK_SIZE, 2 * CHUNK_SIZE}
                with dest.open("wb") as f:
                    f.truncate(len(payload))
                    for off in pre_offsets:
                        f.seek(off)
                        f.write(payload[off : off + CHUNK_SIZE])
                _save_checkpoint(dest, 2026, len(payload), pre_offsets)

                with patch("app.fast_telethon._create_dc_senders", side_effect=fake_create):
                    ok = await fast_download_document(
                        fake_client,
                        fake_msg,
                        dest,
                        max_workers=4,
                        cancel_event=asyncio.Event(),
                        progress_callback=lambda r, t: None,
                    )

                self.assertTrue(ok)
                self.assertEqual(dest.read_bytes(), payload)
                # Only the missing tail chunks (chunk 3 and chunk 4) should have been fetched!
                self.assertEqual(sorted(requested_offsets), [3 * CHUNK_SIZE, 4 * CHUNK_SIZE])
                # Checkpoint metadata file cleaned up on completion
                self.assertFalse(checkpoint_path_for(dest).exists())
                await sender_pool.clear_client(fake_client)

        asyncio.run(_run())

    def test_parallel_failure_hands_off_tail_to_main_client(self) -> None:
        """When parallel sockets repeatedly disconnect on tail chunks, main client finishes cleanly."""
        async def _run() -> None:
            payload = os.urandom(int(2.2 * 1024 * 1024))  # 5 chunks
            main_client_offsets = []

            class AlwaysDropTailSender:
                def __init__(self) -> None:
                    self.disconnected = False

                def is_connected(self) -> bool:
                    return not self.disconnected

                def send(self, req):
                    fut = asyncio.get_running_loop().create_future()
                    if req.offset >= 3 * CHUNK_SIZE:
                        self.disconnected = True
                        fut.set_exception(ConnectionError("DC5 reset"))
                    else:
                        fut.set_result(SimpleNamespace(bytes=payload[req.offset : req.offset + req.limit]))
                    return fut

                async def disconnect(self) -> None:
                    self.disconnected = True

            class FakeMainClient:
                def __init__(self) -> None:
                    self.session = SimpleNamespace(dc_id=5)

                async def __call__(self, req):
                    main_client_offsets.append(req.offset)
                    return SimpleNamespace(bytes=payload[req.offset : req.offset + req.limit])

            async def fake_create(client, dc_id, count, cancel_event):
                return [AlwaysDropTailSender(), AlwaysDropTailSender()]

            async def fake_reconnect_fail(client, dc_id):
                raise ConnectionError("DC5 refusing parallel sockets")

            fake_doc = SimpleNamespace(
                id=2027, access_hash=222, file_reference=b"ref5", dc_id=5, size=len(payload)
            )
            fake_msg = SimpleNamespace(id=13, chat_id=23, document=fake_doc)
            fake_client = FakeMainClient()

            with tempfile.TemporaryDirectory() as tmp:
                dest = Path(tmp) / "tg_doc_2027.part"
                with patch("app.fast_telethon._create_dc_senders", side_effect=fake_create), patch(
                    "app.fast_telethon._connect_single_sender", side_effect=fake_reconnect_fail
                ), patch("app.fast_telethon.STALL_WATCHDOG_SECONDS", 2.0):
                    ok = await asyncio.wait_for(
                        fast_download_document(
                            fake_client,
                            fake_msg,
                            dest,
                            max_workers=4,
                            cancel_event=asyncio.Event(),
                            progress_callback=lambda r, t: None,
                        ),
                        timeout=15.0,
                    )

                self.assertTrue(ok)
                self.assertEqual(dest.read_bytes(), payload)
                self.assertEqual(sorted(main_client_offsets), [3 * CHUNK_SIZE, 4 * CHUNK_SIZE])
                self.assertFalse(checkpoint_path_for(dest).exists())
                await sender_pool.clear_client(fake_client)

        asyncio.run(_run())

    def test_hedged_tail_request_beats_hung_socket_without_waiting_for_timeout(self) -> None:
        """When one socket hangs indefinitely on the last chunk, an idle healthy socket races and finishes immediately."""
        async def _run() -> None:
            payload = os.urandom(int(2.2 * 1024 * 1024))  # 5 chunks

            class HungTailSender:
                def __init__(self, hang_tail: bool) -> None:
                    self.hang_tail = hang_tail
                    self.disconnected = False

                def is_connected(self) -> bool:
                    return not self.disconnected

                def send(self, req):
                    fut = asyncio.get_running_loop().create_future()

                    async def _respond() -> None:
                        if self.hang_tail and req.offset == 4 * CHUNK_SIZE:
                            # Simulate a dead half-open socket that never responds for 60s
                            await asyncio.sleep(60.0)
                            return
                        await asyncio.sleep(0.01)
                        if not fut.done():
                            fut.set_result(SimpleNamespace(bytes=payload[req.offset : req.offset + req.limit]))

                    asyncio.create_task(_respond())
                    return fut

                async def disconnect(self) -> None:
                    self.disconnected = True

            async def fake_create(client, dc_id, count, cancel_event):
                return [HungTailSender(hang_tail=True), HungTailSender(hang_tail=False)]

            fake_doc = SimpleNamespace(
                id=2028, access_hash=333, file_reference=b"ref6", dc_id=5, size=len(payload)
            )
            fake_msg = SimpleNamespace(id=14, chat_id=24, document=fake_doc)
            fake_client = SimpleNamespace(session=SimpleNamespace(dc_id=5))

            with tempfile.TemporaryDirectory() as tmp:
                dest = Path(tmp) / "tg_doc_2028.part"
                with patch("app.fast_telethon._create_dc_senders", side_effect=fake_create), patch(
                    "app.fast_telethon.HEDGE_DELAY_SECONDS", 0.2
                ):
                    # Must complete in < 3.0s even though CHUNK_TIMEOUT_SECONDS is 15s and hung socket sleeps 60s!
                    ok = await asyncio.wait_for(
                        fast_download_document(
                            fake_client,
                            fake_msg,
                            dest,
                            max_workers=4,
                            cancel_event=asyncio.Event(),
                            progress_callback=lambda r, t: None,
                        ),
                        timeout=3.5,
                    )

                self.assertTrue(ok)
                self.assertEqual(dest.read_bytes(), payload)
                await sender_pool.clear_client(fake_client)

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
