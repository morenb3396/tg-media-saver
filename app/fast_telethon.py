from __future__ import annotations

import asyncio
import copy
import json
import logging
import math
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from telethon import TelegramClient, functions, types
from telethon.crypto import AuthKey
from telethon.errors import (
    FileMigrateError,
    FileReferenceEmptyError,
    FileReferenceExpiredError,
    FileReferenceInvalidError,
    FloodPremiumWaitError,
    FloodWaitError,
    LimitInvalidError,
)

_FLOOD_ERRORS = (FloodWaitError, FloodPremiumWaitError)
_FILE_REF_ERRORS = (
    FileReferenceExpiredError,
    FileReferenceEmptyError,
    FileReferenceInvalidError,
)
from telethon.network import MTProtoSender
from telethon.network.connection import ConnectionTcpAbridged
from telethon.tl.alltlobjects import LAYER

from app.task_manager import TaskCancelledError

logger = logging.getLogger(__name__)

# Official Telethon / FastTelethon optimal chunk size (512 KB):
# avoids 1MB proxy stalls & reduces DC5 burst FloodWait penalties.
CHUNK_SIZE = 512 * 1024
# 2 pipelined requests per TCP connection eliminates RTT idle gaps without flooding DC5
PIPELINE_DEPTH = 2
# Use parallel connections for files >= 1 MB
PARALLEL_THRESHOLD_BYTES = 1 * 1024 * 1024
# Telegram drops idle download connections after ~45-60s
SENDER_IDLE_TTL = 35.0
# Global cap on simultaneous parallel download sockets across all concurrent TG tasks
GLOBAL_MAX_CONNECTIONS = 10
# Per-chunk RPC timeout (15s detects dead/stalled sockets fast for 512 KB chunks)
CHUNK_TIMEOUT_SECONDS = 15.0
# If parallel workers make zero chunk progress for this long (outside FloodWait), hand off to main client
STALL_WATCHDOG_SECONDS = 20.0
# Max per-chunk retries in parallel mode before handing remaining chunks off to main client
PARALLEL_MAX_CHUNK_RETRIES = 6
# Hedged tail request delay: when queue drains, idle healthy sockets race any straggler chunk older than this
HEDGE_DELAY_SECONDS = 2.0
# Max extra speculative (hedged) copies per straggler tail chunk
MAX_HEDGES_PER_CHUNK = 2


class _NeedDcMigration(Exception):
    def __init__(self, new_dc: int) -> None:
        self.new_dc = new_dc


class _CdnFallback(Exception):
    """Signal fallback to Telethon standard download_media on CDN redirects."""


def _silence_future_exception(fut: asyncio.Future) -> None:
    """Prevent asyncio 'Future exception was never retrieved' log noise on aborted RPCs."""
    if not fut.cancelled():
        try:
            fut.exception()
        except Exception:
            pass


async def _await_rpc_future(fut: asyncio.Future, timeout: float) -> Any:
    """
    Await a Telethon MTProtoSender Future with timeout using asyncio.wait.
    Avoids Python 3.8 asyncio.wait_for orphan-future 'Future exception was never retrieved' warnings.
    """
    fut.add_done_callback(_silence_future_exception)
    done, _ = await asyncio.wait({fut}, timeout=timeout)
    if not done:
        raise asyncio.TimeoutError()
    return fut.result()


def checkpoint_path_for(part_path: Path) -> Path:
    return Path(f"{part_path}.json")


def cleanup_checkpoint_files(part_path: Path) -> None:
    for p in (part_path, checkpoint_path_for(part_path)):
        if p.exists():
            try:
                p.unlink()
            except OSError:
                pass


def _load_checkpoint(part_path: Path, doc_id: int, file_size: int) -> Set[int]:
    meta_path = checkpoint_path_for(part_path)
    if not part_path.is_file() or not meta_path.is_file():
        return set()
    try:
        if part_path.stat().st_size != file_size:
            return set()
        data = json.loads(meta_path.read_text(encoding="utf-8"))
        if (
            data.get("doc_id") == doc_id
            and data.get("file_size") == file_size
            and data.get("chunk_size") == CHUNK_SIZE
            and isinstance(data.get("written_offsets"), list)
        ):
            valid_offsets = {
                int(off)
                for off in data["written_offsets"]
                if 0 <= int(off) < file_size and int(off) % CHUNK_SIZE == 0
            }
            return valid_offsets
    except Exception:
        pass
    return set()


def _save_checkpoint(
    part_path: Path, doc_id: int, file_size: int, written_offsets: Set[int]
) -> None:
    meta_path = checkpoint_path_for(part_path)
    tmp_path = Path(f"{meta_path}.tmp")
    try:
        payload = {
            "doc_id": doc_id,
            "file_size": file_size,
            "chunk_size": CHUNK_SIZE,
            "written_offsets": sorted(written_offsets),
        }
        tmp_path.write_text(json.dumps(payload), encoding="utf-8")
        tmp_path.replace(meta_path)
    except Exception:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


async def _save_checkpoint_async(
    part_path: Path, doc_id: int, file_size: int, written_offsets: Set[int]
) -> None:
    """Offload atomic checkpoint write+rename to a thread pool so NAS HDD I/O never stalls the event loop."""
    snapshot = set(written_offsets)
    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, _save_checkpoint, part_path, doc_id, file_size, snapshot)


class _WarmSenderPool:
    """
    Per-(client, dc_id) warm pool & global connection budget tracker.
    Prevents multiple concurrent TG downloads from exceeding Telegram DC socket limits.
    """

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._pool: Dict[Tuple[int, int], List[Tuple[MTProtoSender, float]]] = {}
        self._dc_keys: Dict[Tuple[int, int], bytes] = {}
        self._active_downloads: int = 0

    async def begin_download(self, desired_workers: int) -> int:
        async with self._lock:
            self._active_downloads += 1
            active = self._active_downloads
        cap = max(GLOBAL_MAX_CONNECTIONS, min(16, desired_workers))
        budget = max(2, cap // active)
        return min(desired_workers, budget)

    async def end_download(self) -> None:
        async with self._lock:
            self._active_downloads = max(0, self._active_downloads - 1)

    async def acquire(
        self, client: TelegramClient, dc_id: int, count: int
    ) -> List[MTProtoSender]:
        key = (id(client), dc_id)
        now = time.monotonic()
        reusable: List[MTProtoSender] = []
        stale: List[MTProtoSender] = []

        async with self._lock:
            bucket = self._pool.get(key, [])
            remaining: List[Tuple[MTProtoSender, float]] = []
            for sender, ts in bucket:
                if (
                    len(reusable) < count
                    and (now - ts) <= SENDER_IDLE_TTL
                    and sender.is_connected()
                ):
                    reusable.append(sender)
                elif (now - ts) > SENDER_IDLE_TTL or not sender.is_connected():
                    stale.append(sender)
                else:
                    remaining.append((sender, ts))
            self._pool[key] = remaining

        if stale:
            await _close_senders(stale)
        return reusable

    async def release(
        self,
        client: TelegramClient,
        dc_id: int,
        senders: List[MTProtoSender],
        max_keep: int = 8,
    ) -> None:
        key = (id(client), dc_id)
        now = time.monotonic()
        to_close: List[MTProtoSender] = []

        async with self._lock:
            bucket = self._pool.setdefault(key, [])
            for s in senders:
                if s.is_connected() and len(bucket) < max_keep:
                    bucket.append((s, now))
                else:
                    to_close.append(s)

        if to_close:
            await _close_senders(to_close)

    def get_cached_dc_key(self, client: TelegramClient, dc_id: int) -> Optional[bytes]:
        return self._dc_keys.get((id(client), dc_id))

    def set_cached_dc_key(self, client: TelegramClient, dc_id: int, key_bytes: bytes) -> None:
        self._dc_keys[(id(client), dc_id)] = key_bytes

    async def clear_client(self, client: TelegramClient) -> None:
        cid = id(client)
        to_close: List[MTProtoSender] = []
        async with self._lock:
            for k in list(self._pool.keys()):
                if k[0] == cid:
                    to_close.extend(s for s, _ in self._pool.pop(k, []))
            for k in list(self._dc_keys.keys()):
                if k[0] == cid:
                    self._dc_keys.pop(k, None)
        if to_close:
            await _close_senders(to_close)


sender_pool = _WarmSenderPool()


def choose_worker_count(file_size: int, max_workers: int) -> int:
    max_workers = max(1, min(16, int(max_workers)))
    if file_size < PARALLEL_THRESHOLD_BYTES or max_workers <= 1:
        return 1
    if file_size < 4 * 1024 * 1024:
        return min(max_workers, 3)
    if file_size < 16 * 1024 * 1024:
        return min(max_workers, 5)
    return max_workers


async def _close_one_sender(sender: MTProtoSender) -> None:
    """Safely disconnect a sender with strict timeouts so half-open sockets can never hang."""
    disc_fut = getattr(sender, "disconnected", None)
    if disc_fut is not None and isinstance(disc_fut, asyncio.Future):
        disc_fut.add_done_callback(_silence_future_exception)
    try:
        await asyncio.wait_for(sender.disconnect(), timeout=4.0)
    except Exception:
        conn = getattr(sender, "_connection", None)
        if conn is not None:
            try:
                await asyncio.wait_for(conn.disconnect(), timeout=1.5)
            except Exception:
                pass


async def _close_senders(senders: List[MTProtoSender]) -> None:
    if not senders:
        return
    await asyncio.gather(
        *(_close_one_sender(s) for s in senders),
        return_exceptions=True,
    )


async def _connect_single_sender(
    client: TelegramClient,
    dc_id: int,
) -> MTProtoSender:
    """
    Create and authorize ONE fresh ConnectionTcpAbridged MTProtoSender for `dc_id`.
    - Same DC: connect directly to client.session.server_address reusing session auth_key
      (no redundant GetConfigRequest RPC spam).
    - Cross DC: export authorization once and cache the DC auth key for sibling sockets.
    """
    is_same_dc = dc_id == client.session.dc_id
    if is_same_dc and getattr(client.session, "server_address", None):
        ip_address = client.session.server_address
        port = int(getattr(client.session, "port", 443) or 443)
    else:
        dc = await asyncio.wait_for(client._get_dc(dc_id), timeout=15.0)
        ip_address = dc.ip_address
        port = dc.port

    async def _raw_connect(auth_key: Optional[AuthKey]) -> MTProtoSender:
        sender = MTProtoSender(auth_key, loggers=client._log, auto_reconnect=False)
        conn = ConnectionTcpAbridged(
            ip_address,
            port,
            dc_id,
            loggers=client._log,
            proxy=client._proxy,
            local_addr=client._local_addr,
        )
        await asyncio.wait_for(sender.connect(conn), timeout=20.0)
        disc_fut = getattr(sender, "disconnected", None)
        if disc_fut is not None and isinstance(disc_fut, asyncio.Future):
            disc_fut.add_done_callback(_silence_future_exception)
        return sender

    cached_key = (
        client.session.auth_key.key
        if is_same_dc
        else sender_pool.get_cached_dc_key(client, dc_id)
    )

    if cached_key:
        return await _raw_connect(AuthKey(cached_key))

    # Cross-DC first-time authorization export
    first = await _raw_connect(None)
    try:
        auth = await asyncio.wait_for(
            client(functions.auth.ExportAuthorizationRequest(dc_id)),
            timeout=15.0,
        )
        init_req = copy.copy(client._init_request)
        init_req.query = functions.auth.ImportAuthorizationRequest(
            id=auth.id, bytes=auth.bytes
        )
        fut = first.send(functions.InvokeWithLayerRequest(LAYER, init_req))
        await _await_rpc_future(fut, timeout=15.0)
        if first.auth_key and first.auth_key.key:
            sender_pool.set_cached_dc_key(client, dc_id, first.auth_key.key)
        return first
    except Exception:
        await _close_senders([first])
        raise


async def _create_dc_senders(
    client: TelegramClient,
    dc_id: int,
    count: int,
    cancel_event: asyncio.Event,
) -> List[MTProtoSender]:
    """Acquire warm senders and top up to `count` connected senders with gentle stagger."""
    senders = await sender_pool.acquire(client, dc_id, count)
    needed = count - len(senders)
    if needed <= 0:
        return senders

    is_same_dc = dc_id == client.session.dc_id
    created: List[MTProtoSender] = []
    try:
        if not is_same_dc and not sender_pool.get_cached_dc_key(client, dc_id):
            first = await _connect_single_sender(client, dc_id)
            created.append(first)
            needed -= 1
            if cancel_event.is_set():
                raise TaskCancelledError("任务已取消")

        async def _staggered(idx: int) -> MTProtoSender:
            if idx > 0:
                await asyncio.sleep(0.08 * idx)
            return await _connect_single_sender(client, dc_id)

        if needed > 0:
            results = await asyncio.gather(
                *(_staggered(i) for i in range(needed)),
                return_exceptions=True,
            )
            for res in results:
                if isinstance(res, MTProtoSender):
                    created.append(res)
                else:
                    logger.debug("并行连接初始化失败（忽略单个）: %s", res)

        senders.extend(created)
        if not senders:
            raise RuntimeError(f"无法建立到 DC{dc_id} 的并行下载连接")
        return senders

    except Exception:
        await _close_senders(created)
        await _close_senders(senders)
        raise


def _build_doc_location(doc: Any) -> types.InputDocumentFileLocation:
    return types.InputDocumentFileLocation(
        id=doc.id,
        access_hash=doc.access_hash,
        file_reference=doc.file_reference,
        thumb_size="",
    )


async def fast_download_document(
    client: TelegramClient,
    msg: Any,
    dest_path: Path,
    *,
    max_workers: int = 6,
    cancel_event: asyncio.Event,
    progress_callback: Callable[[int, int], None],
) -> bool:
    """
    Self-healing, resumable high-throughput parallel MTProto downloader:
      - ConnectionTcpAbridged + 512 KB chunks + 2x pipelining per connection
      - Resumable chunk checkpointing (.part + .part.json) so interrupted large videos
        never waste already-downloaded data or Telegram DC rate-limit quota
      - Shared FloodWait gate so all lanes pause cleanly instead of hammering DC5
      - Non-destructive timeout handling + capped exponential-backoff self-healing
    """
    doc = getattr(msg, "document", None)
    if doc is None or not getattr(doc, "size", 0):
        return False

    file_size = int(doc.size)
    desired_workers = choose_worker_count(file_size, max_workers)
    if desired_workers <= 1:
        return False

    workers_target = await sender_pool.begin_download(desired_workers)
    try:
        return await _fast_download_inner(
            client=client,
            msg=msg,
            doc=doc,
            file_size=file_size,
            dest_path=dest_path,
            workers_target=workers_target,
            cancel_event=cancel_event,
            progress_callback=progress_callback,
        )
    finally:
        await sender_pool.end_download()


async def _fast_download_inner(
    client: TelegramClient,
    msg: Any,
    doc: Any,
    file_size: int,
    dest_path: Path,
    workers_target: int,
    cancel_event: asyncio.Event,
    progress_callback: Callable[[int, int], None],
) -> bool:
    doc_id = int(doc.id)
    dc_id = int(getattr(doc, "dc_id", client.session.dc_id))
    location_holder = [_build_doc_location(doc)]
    refresh_lock = asyncio.Lock()

    async def refresh_file_reference() -> None:
        async with refresh_lock:
            fresh = await asyncio.wait_for(
                client.get_messages(msg.chat_id, ids=msg.id),
                timeout=20.0,
            )
            fresh_doc = getattr(fresh, "document", None) if fresh else None
            if fresh_doc is None:
                raise RuntimeError("刷新文件引用失败：原始消息已不可访问")
            location_holder[0] = _build_doc_location(fresh_doc)

    async def finish_remaining_via_main_client(
        written_offsets: Set[int],
        cur_dc_id: int,
    ) -> bool:
        """
        Finish any missing chunks directly over the already-authenticated main Bot client
        (or Telethon's borrowed exported sender if cross-DC), preserving 100% of data already
        written to `dest_path`. Prevents tail-chunk stalls when DC5 resets parallel sockets.
        """
        missing_offsets = [
            i * CHUNK_SIZE
            for i in range(total_chunks)
            if (i * CHUNK_SIZE) not in written_offsets
        ]
        if not missing_offsets:
            return True

        logger.info(
            "主连接兜底续传启动: 剩余 %d/%d 片 (%.2f MB) | DC%d",
            len(missing_offsets),
            total_chunks,
            sum(min(CHUNK_SIZE, file_size - off) for off in missing_offsets) / (1024 * 1024),
            cur_dc_id,
        )

        # Ensure dest_path exists and is properly sized
        file_mode = "r+b" if dest_path.is_file() else "wb"
        fh = dest_path.open(file_mode)
        received_now = sum(min(CHUNK_SIZE, file_size - off) for off in written_offsets)
        since_ckpt = 0
        exported_sender = None
        try:
            if file_mode == "wb":
                fh.truncate(file_size)

            async def _invoke_get_file(req: functions.upload.GetFileRequest) -> Any:
                nonlocal exported_sender
                if cur_dc_id == client.session.dc_id:
                    main_sender = getattr(client, "_sender", None)
                    if main_sender is not None and getattr(main_sender, "is_connected", lambda: False)():
                        fut = main_sender.send(req)
                        return await _await_rpc_future(fut, timeout=20.0)
                    return await asyncio.wait_for(client(req), timeout=25.0)
                if exported_sender is None:
                    exported_sender = await asyncio.wait_for(
                        client._borrow_exported_sender(cur_dc_id),
                        timeout=20.0,
                    )
                return await asyncio.wait_for(
                    client._call(exported_sender, req),
                    timeout=25.0,
                )

            idx = 0
            while idx < len(missing_offsets):
                if cancel_event.is_set():
                    raise TaskCancelledError("用户取消了 Telegram 下载")

                offset = missing_offsets[idx]
                expected_len = min(CHUNK_SIZE, file_size - offset)
                chunk_ok = False
                last_err: Optional[Exception] = None

                for attempt in range(6):
                    if cancel_event.is_set():
                        raise TaskCancelledError("用户取消了 Telegram 下载")
                    req = functions.upload.GetFileRequest(
                        location=location_holder[0],
                        offset=offset,
                        limit=CHUNK_SIZE,
                        precise=False,
                        cdn_supported=False,
                    )
                    try:
                        res = await _invoke_get_file(req)
                        if isinstance(res, types.upload.FileCdnRedirect):
                            return False
                        chunk_bytes = getattr(res, "bytes", b"") or b""
                        if len(chunk_bytes) < expected_len:
                            last_err = RuntimeError(
                                f"主连接分片 {offset} 读取不完整 ({len(chunk_bytes)}/{expected_len})"
                            )
                            await asyncio.sleep(1.0)
                            continue
                        fh.seek(offset)
                        fh.write(chunk_bytes[:expected_len])
                        written_offsets.add(offset)
                        received_now += expected_len
                        since_ckpt += 1
                        if since_ckpt >= 4 or len(written_offsets) >= total_chunks:
                            since_ckpt = 0
                            fh.flush()
                            if len(written_offsets) < total_chunks:
                                await _save_checkpoint_async(
                                    dest_path, doc_id, file_size, written_offsets
                                )
                        progress_callback(min(received_now, file_size), file_size)
                        chunk_ok = True
                        break
                    except FileMigrateError as exc:
                        cur_dc_id = exc.new_dc
                        if exported_sender is not None:
                            try:
                                await client._return_exported_sender(exported_sender)
                            except Exception:
                                pass
                            exported_sender = None
                        continue
                    except _FILE_REF_ERRORS:
                        await refresh_file_reference()
                        continue
                    except _FLOOD_ERRORS as exc:
                        wait_s = min(int(getattr(exc, "seconds", 5)) + 1, 30)
                        logger.info("主连接续传触发限流，等待 %ds 后继续", wait_s)
                        try:
                            await asyncio.wait_for(cancel_event.wait(), timeout=wait_s)
                            raise TaskCancelledError("用户取消了 Telegram 下载")
                        except asyncio.TimeoutError:
                            continue
                    except TaskCancelledError:
                        raise
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        last_err = exc
                        logger.warning(
                            "主连接续传分片 %d 第 %d/6 次失败 (%s: %s)",
                            offset,
                            attempt + 1,
                            exc.__class__.__name__,
                            exc,
                        )
                        if exported_sender is not None:
                            try:
                                await client._return_exported_sender(exported_sender)
                            except Exception:
                                pass
                            exported_sender = None
                        backoff = min(5.0, 1.0 + attempt)
                        try:
                            await asyncio.wait_for(cancel_event.wait(), timeout=backoff)
                            raise TaskCancelledError("用户取消了 Telegram 下载")
                        except asyncio.TimeoutError:
                            continue

                if not chunk_ok:
                    raise RuntimeError(
                        f"主连接续传分片 {offset} 失败：{last_err or '未知错误'}"
                    )
                idx += 1

            fh.flush()
            meta_path = checkpoint_path_for(dest_path)
            if meta_path.exists():
                try:
                    meta_path.unlink()
                except OSError:
                    pass
            logger.info("主连接兜底续传完成 (100%)")
            return True
        finally:
            fh.close()
            if written_offsets and len(written_offsets) < total_chunks and not cancel_event.is_set():
                _save_checkpoint(dest_path, doc_id, file_size, written_offsets)
            if exported_sender is not None:
                try:
                    await asyncio.wait_for(
                        client._return_exported_sender(exported_sender),
                        timeout=4.0,
                    )
                except Exception:
                    pass

    # Check if we can resume from an existing checkpoint
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    resumed_offsets = _load_checkpoint(dest_path, doc_id, file_size)
    total_chunks = math.ceil(file_size / CHUNK_SIZE)

    if len(resumed_offsets) == total_chunks and total_chunks > 0:
        # Already 100% downloaded in checkpoint!
        meta_path = checkpoint_path_for(dest_path)
        if meta_path.exists():
            try:
                meta_path.unlink()
            except OSError:
                pass
        progress_callback(file_size, file_size)
        return True

    for _migration_attempt in range(2):
        if cancel_event.is_set():
            raise TaskCancelledError("任务已取消")

        senders = await _create_dc_senders(client, dc_id, workers_target, cancel_event)
        remaining_chunks = total_chunks - len(resumed_offsets)
        pipeline_depth = min(PIPELINE_DEPTH, max(1, math.ceil(remaining_chunks / len(senders))))
        total_lanes = len(senders) * pipeline_depth

        if resumed_offsets:
            resumed_bytes = sum(min(CHUNK_SIZE, file_size - off) for off in resumed_offsets)
            logger.info(
                "检测到断点缓存，从 %.1f / %.1f MB (%.1f%%) 续传 | DC%d | %d 连接 × %d 流水线",
                resumed_bytes / (1024 * 1024),
                file_size / (1024 * 1024),
                (resumed_bytes / file_size) * 100.0,
                dc_id,
                len(senders),
                pipeline_depth,
            )
        else:
            resumed_bytes = 0
            logger.info(
                "启动高速并发下载: DC%d | %d 条连接 × %d 路流水线 (512KB/片, Abridged) | 总大小 %.2f MB",
                dc_id,
                len(senders),
                pipeline_depth,
                file_size / (1024 * 1024),
            )

        slot_senders: List[Optional[MTProtoSender]] = list(senders)
        slot_locks: List[asyncio.Lock] = [asyncio.Lock() for _ in senders]
        slot_failures: List[int] = [0 for _ in senders]
        slot_timeouts: List[int] = [0 for _ in senders]
        slot_dirty: Set[int] = set()

        chunk_queue: asyncio.Queue[Optional[Tuple[int, int]]] = asyncio.Queue()
        for idx in range(total_chunks):
            off = idx * CHUNK_SIZE
            if off not in resumed_offsets:
                chunk_queue.put_nowait((off, 0))

        written_offsets: Set[int] = set(resumed_offsets)
        received_bytes = resumed_bytes
        chunks_since_checkpoint = 0
        alive_lanes = total_lanes
        abort_exc: List[BaseException] = []
        stop_workers = asyncio.Event()
        need_main_fallback = False
        last_progress_ts = time.monotonic()

        # Track in-flight tail chunks so idle healthy sockets can issue hedged requests (eliminates 99.x% stalls)
        in_flight_started: Dict[int, float] = {}
        in_flight_owners: Dict[int, Set[int]] = {}
        hedge_counts: Dict[int, int] = {}

        # Shared FloodWait coordination gate (prevents all lanes from hammering DC5 simultaneously)
        flood_until = 0.0
        last_flood_log = 0.0
        # Adaptive pipeline downshift: once FloodWait hits, drop 2x pipelining to 1x to prevent repeat floods
        throttled_mode = False

        lane_tasks: List[asyncio.Task] = []

        def wake_all_lanes(cancel_running: bool = False) -> None:
            stop_workers.set()
            for _ in range(total_lanes + 4):
                chunk_queue.put_nowait(None)
            if cancel_running:
                cur = asyncio.current_task()
                for lt in lane_tasks:
                    if lt is not cur and not lt.done():
                        lt.cancel()

        def pick_straggler_for_hedge(conn_idx: int) -> Optional[int]:
            """Pick the oldest in-flight chunk not already owned by `conn_idx` if it has lagged >= HEDGE_DELAY_SECONDS."""
            now_m = time.monotonic()
            if now_m < flood_until:
                return None
            best_off: Optional[int] = None
            best_age = HEDGE_DELAY_SECONDS
            for off, started_at in list(in_flight_started.items()):
                if off in written_offsets:
                    in_flight_started.pop(off, None)
                    in_flight_owners.pop(off, None)
                    continue
                if hedge_counts.get(off, 0) >= MAX_HEDGES_PER_CHUNK:
                    continue
                if conn_idx in in_flight_owners.get(off, set()):
                    continue
                age = now_m - started_at
                if age >= best_age:
                    best_age = age
                    best_off = off
            if best_off is not None:
                hedge_counts[best_off] = hedge_counts.get(best_off, 0) + 1
                in_flight_started[best_off] = now_m
                in_flight_owners.setdefault(best_off, set()).add(conn_idx)
            return best_off

        async def wait_flood_gate() -> bool:
            """Sleep cooperatively if DC5 asked any lane to back off. Returns False if cancelled."""
            now_m = time.monotonic()
            if flood_until > now_m:
                delay = min(30.0, flood_until - now_m)
                try:
                    await asyncio.wait_for(cancel_event.wait(), timeout=delay)
                    return False
                except asyncio.TimeoutError:
                    pass
            return not cancel_event.is_set() and not stop_workers.is_set()

        async def ensure_healthy_sender(
            conn_idx: int, broken_sender: Optional[MTProtoSender]
        ) -> Optional[MTProtoSender]:
            """Replace a dead sender in slot `conn_idx` with capped exponential backoff (never permanently kills slots)."""
            async with slot_locks[conn_idx]:
                if cancel_event.is_set() or stop_workers.is_set():
                    return None
                current = slot_senders[conn_idx]
                if current is not None and current is not broken_sender and current.is_connected():
                    return current

                if broken_sender is not None:
                    await _close_senders([broken_sender])
                    if slot_senders[conn_idx] is broken_sender:
                        slot_senders[conn_idx] = None

                slot_failures[conn_idx] += 1
                backoff = min(15.0, 1.0 * (2 ** min(4, slot_failures[conn_idx] - 1)))
                try:
                    await asyncio.wait_for(cancel_event.wait(), timeout=backoff)
                    return None
                except asyncio.TimeoutError:
                    pass

                if stop_workers.is_set() or cancel_event.is_set():
                    return None

                try:
                    fresh = await _connect_single_sender(client, dc_id)
                    slot_senders[conn_idx] = fresh
                    slot_timeouts[conn_idx] = 0
                    logger.debug("下载连接 #%d 断线已自愈重连", conn_idx)
                    return fresh
                except Exception as exc:
                    logger.debug("下载连接 #%d 重连暂未成功 (%s)，稍后继续重试", conn_idx, exc)
                    return None

        # Open existing file in r+b if resuming, otherwise create & pre-size cleanly
        file_mode = "r+b" if resumed_offsets and dest_path.is_file() else "wb"
        fh = dest_path.open(file_mode)
        try:
            if file_mode == "wb":
                fh.truncate(file_size)
            if resumed_bytes > 0:
                progress_callback(min(resumed_bytes, file_size), file_size)

            async def pipeline_lane(conn_idx: int, lane_idx: int) -> None:
                nonlocal received_bytes, chunks_since_checkpoint, alive_lanes
                nonlocal flood_until, last_flood_log, last_progress_ts, need_main_fallback
                nonlocal throttled_mode
                try:
                    while not stop_workers.is_set() and not cancel_event.is_set():
                        # Adaptive downshift: retire secondary pipeline lanes when DC rate-limits
                        if throttled_mode and lane_idx > 0:
                            return
                        if not await wait_flood_gate():
                            return

                        is_hedged = False
                        try:
                            item = await asyncio.wait_for(chunk_queue.get(), timeout=1.0)
                        except asyncio.TimeoutError:
                            if stop_workers.is_set() or cancel_event.is_set():
                                return
                            if len(written_offsets) >= total_chunks:
                                wake_all_lanes()
                                return
                            # Only use primary lane (lane_idx == 0) of healthy sockets for tail hedging
                            sender_cur = slot_senders[conn_idx]
                            if (
                                lane_idx == 0
                                and sender_cur is not None
                                and sender_cur.is_connected()
                                and slot_timeouts[conn_idx] == 0
                            ):
                                hedge_off = pick_straggler_for_hedge(conn_idx)
                                if hedge_off is not None:
                                    item = (hedge_off, 0)
                                    is_hedged = True
                                else:
                                    continue
                            else:
                                continue

                        if item is None or stop_workers.is_set() or cancel_event.is_set():
                            return

                        offset, retries = item
                        if offset in written_offsets:
                            continue

                        sender = slot_senders[conn_idx]
                        if sender is None or not sender.is_connected():
                            sender = await ensure_healthy_sender(conn_idx, sender)
                            if sender is None:
                                if not is_hedged:
                                    if retries + 1 >= PARALLEL_MAX_CHUNK_RETRIES:
                                        need_main_fallback = True
                                        wake_all_lanes()
                                        return
                                    chunk_queue.put_nowait((offset, retries + 1))
                                try:
                                    await asyncio.wait_for(cancel_event.wait(), timeout=2.0)
                                    return
                                except asyncio.TimeoutError:
                                    continue

                        if not await wait_flood_gate():
                            if not is_hedged and offset not in written_offsets:
                                chunk_queue.put_nowait((offset, retries))
                            return

                        if not is_hedged:
                            in_flight_started[offset] = time.monotonic()
                            in_flight_owners.setdefault(offset, set()).add(conn_idx)

                        try:
                            req = functions.upload.GetFileRequest(
                                location=location_holder[0],
                                offset=offset,
                                limit=CHUNK_SIZE,
                                precise=False,
                                cdn_supported=False,
                            )
                            fut = sender.send(req)
                            res = await _await_rpc_future(fut, timeout=CHUNK_TIMEOUT_SECONDS)

                            if cancel_event.is_set() or stop_workers.is_set():
                                slot_dirty.add(conn_idx)
                                return

                            if isinstance(res, types.upload.FileCdnRedirect):
                                abort_exc.append(_CdnFallback())
                                wake_all_lanes()
                                return

                            chunk_bytes = getattr(res, "bytes", b"") or b""
                            expected_len = min(CHUNK_SIZE, file_size - offset)
                            if len(chunk_bytes) < expected_len:
                                if not is_hedged and offset not in written_offsets:
                                    if retries + 1 < PARALLEL_MAX_CHUNK_RETRIES:
                                        chunk_queue.put_nowait((offset, retries + 1))
                                        continue
                                    need_main_fallback = True
                                    wake_all_lanes()
                                    return
                                continue

                            # Success! Reset failure/timeout counters for this healthy slot
                            slot_failures[conn_idx] = 0
                            slot_timeouts[conn_idx] = 0
                            last_progress_ts = time.monotonic()
                            in_flight_started.pop(offset, None)
                            in_flight_owners.pop(offset, None)

                            if offset not in written_offsets:
                                fh.seek(offset)
                                fh.write(chunk_bytes[:expected_len])
                                written_offsets.add(offset)
                                received_bytes += expected_len
                                chunks_since_checkpoint += 1
                                if chunks_since_checkpoint >= 16:
                                    chunks_since_checkpoint = 0
                                    fh.flush()
                                    await _save_checkpoint_async(
                                        dest_path, doc_id, file_size, written_offsets
                                    )
                                progress_callback(min(received_bytes, file_size), file_size)
                                if len(written_offsets) >= total_chunks:
                                    wake_all_lanes(cancel_running=True)
                                    return

                        except FileMigrateError as exc:
                            abort_exc.append(_NeedDcMigration(exc.new_dc))
                            wake_all_lanes()
                            return

                        except LimitInvalidError as exc:
                            abort_exc.append(exc)
                            wake_all_lanes()
                            return

                        except _FILE_REF_ERRORS:
                            if retries < 4:
                                try:
                                    await refresh_file_reference()
                                    if not is_hedged and offset not in written_offsets:
                                        chunk_queue.put_nowait((offset, retries + 1))
                                    continue
                                except Exception as ref_exc:
                                    logger.warning("刷新文件引用失败 (%s)，尝试主连接兜底", ref_exc)
                            need_main_fallback = True
                            wake_all_lanes()
                            return

                        except _FLOOD_ERRORS as exc:
                            wait_s = min(int(getattr(exc, "seconds", 5)) + 1, 30)
                            flood_until = max(flood_until, time.monotonic() + wait_s)
                            last_progress_ts = time.monotonic()
                            throttled_mode = True
                            now_log = time.monotonic()
                            if now_log - last_flood_log >= 8.0:
                                last_flood_log = now_log
                                logger.info(
                                    "DC%d 触发限流 (%s)，协同退避 %ds 并自动降档流水线",
                                    dc_id,
                                    exc.__class__.__name__,
                                    wait_s,
                                )
                            if not is_hedged and offset not in written_offsets:
                                chunk_queue.put_nowait((offset, retries))
                            if not await wait_flood_gate():
                                return
                            continue

                        except TaskCancelledError:
                            slot_dirty.add(conn_idx)
                            wake_all_lanes()
                            return

                        except asyncio.CancelledError:
                            slot_dirty.add(conn_idx)
                            raise

                        except asyncio.TimeoutError:
                            slot_timeouts[conn_idx] += 1
                            in_flight_owners.get(offset, set()).discard(conn_idx)
                            if not is_hedged and offset not in written_offsets:
                                if retries + 1 >= PARALLEL_MAX_CHUNK_RETRIES:
                                    logger.info(
                                        "并行通道分片 %d 连续超时，切换主连接兜底续传", offset
                                    )
                                    slot_dirty.add(conn_idx)
                                    need_main_fallback = True
                                    wake_all_lanes()
                                    return
                                chunk_queue.put_nowait((offset, retries + 1))
                            # Immediately replace timed-out socket so it never blocks another chunk
                            logger.debug("连接 #%d 响应超时，平滑重连替换", conn_idx)
                            await ensure_healthy_sender(conn_idx, sender)
                            continue

                        except Exception as exc:
                            in_flight_owners.get(offset, set()).discard(conn_idx)
                            if is_hedged or offset in written_offsets:
                                await ensure_healthy_sender(conn_idx, sender)
                                continue
                            if retries + 1 < PARALLEL_MAX_CHUNK_RETRIES and not cancel_event.is_set():
                                chunk_queue.put_nowait((offset, retries + 1))
                                logger.debug(
                                    "连接 #%d-%d 分片 %d 传输中断 (%s)，重试 %d/%d",
                                    conn_idx,
                                    lane_idx,
                                    offset,
                                    exc,
                                    retries + 1,
                                    PARALLEL_MAX_CHUNK_RETRIES,
                                )
                                await ensure_healthy_sender(conn_idx, sender)
                                continue
                            slot_dirty.add(conn_idx)
                            logger.info(
                                "并行通道分片 %d 多次中断 (%s)，切换主连接兜底续传",
                                offset,
                                exc,
                            )
                            need_main_fallback = True
                            wake_all_lanes()
                            return
                finally:
                    alive_lanes -= 1
                    if (
                        alive_lanes <= 0
                        and len(written_offsets) < total_chunks
                        and not abort_exc
                        and not need_main_fallback
                        and not cancel_event.is_set()
                    ):
                        need_main_fallback = True
                        wake_all_lanes()

            lane_tasks.extend(
                asyncio.create_task(
                    pipeline_lane(c_idx, l_idx),
                    name=f"tg-pipe-{c_idx}-{l_idx}",
                )
                for c_idx in range(len(slot_senders))
                for l_idx in range(pipeline_depth)
            )

            async def cancel_watcher() -> None:
                await cancel_event.wait()
                wake_all_lanes()
                for lt in lane_tasks:
                    if not lt.done():
                        lt.cancel()

            async def stall_watchdog() -> None:
                nonlocal need_main_fallback
                while not stop_workers.is_set() and not cancel_event.is_set():
                    await asyncio.sleep(3.0)
                    if stop_workers.is_set() or cancel_event.is_set():
                        return
                    now_m = time.monotonic()
                    # Do not trigger stall watchdog while cooperatively sleeping in FloodWait
                    if now_m < flood_until + 5.0:
                        continue
                    if (
                        len(written_offsets) < total_chunks
                        and (now_m - last_progress_ts) >= STALL_WATCHDOG_SECONDS
                    ):
                        remaining = total_chunks - len(written_offsets)
                        logger.info(
                            "并行下载通道停滞 %ds（已完成 %d/%d 片），自动切换至主连接续传剩余 %d 片",
                            int(now_m - last_progress_ts),
                            len(written_offsets),
                            total_chunks,
                            remaining,
                        )
                        need_main_fallback = True
                        wake_all_lanes()
                        for lt in lane_tasks:
                            if not lt.done():
                                lt.cancel()
                        return

            watcher = asyncio.create_task(cancel_watcher())
            watchdog = asyncio.create_task(stall_watchdog())
            try:
                await asyncio.gather(*lane_tasks, return_exceptions=True)
            finally:
                watcher.cancel()
                watchdog.cancel()
                await asyncio.gather(watcher, watchdog, return_exceptions=True)

            fh.flush()

        finally:
            fh.close()
            # Persist resume checkpoint if partially downloaded and NOT explicitly cancelled
            if written_offsets and len(written_offsets) < total_chunks and not cancel_event.is_set():
                _save_checkpoint(dest_path, doc_id, file_size, written_offsets)
            elif len(written_offsets) >= total_chunks:
                meta_path = checkpoint_path_for(dest_path)
                if meta_path.exists():
                    try:
                        meta_path.unlink()
                    except OSError:
                        pass

            live_senders = [s for s in slot_senders if s is not None]
            if (
                cancel_event.is_set()
                or abort_exc
                or need_main_fallback
                or len(written_offsets) != total_chunks
            ):
                await _close_senders(live_senders)
            else:
                clean = [
                    s
                    for i, s in enumerate(slot_senders)
                    if s is not None and i not in slot_dirty and s.is_connected()
                ]
                dirty = [
                    s
                    for i, s in enumerate(slot_senders)
                    if s is not None and (i in slot_dirty or not s.is_connected())
                ]
                if dirty:
                    await _close_senders(dirty)
                if clean:
                    await sender_pool.release(client, dc_id, clean)

        if cancel_event.is_set():
            raise TaskCancelledError("用户取消了 Telegram 下载")

        if abort_exc:
            first_err = abort_exc[0]
            if isinstance(first_err, _NeedDcMigration):
                dc_id = first_err.new_dc
                resumed_offsets = written_offsets
                logger.info("文件位于 DC%d，自动迁移并行连接续传", dc_id)
                continue
            if isinstance(first_err, (_CdnFallback, LimitInvalidError)):
                logger.info("检测到 %s，回退标准下载模式", first_err.__class__.__name__)
                return False
            if received_bytes == 0:
                logger.warning("并行下载未能启动 (%s)，回退标准下载模式", first_err)
                return False

        if len(written_offsets) < total_chunks:
            if await finish_remaining_via_main_client(written_offsets, dc_id):
                if dest_path.is_file() and dest_path.stat().st_size == file_size:
                    return True
                raise RuntimeError(
                    f"下载文件大小校验不一致 ({dest_path.stat().st_size if dest_path.is_file() else 0}/{file_size})"
                )
            if received_bytes == 0:
                return False
            raise RuntimeError(
                f"下载中断（已缓存 {len(written_offsets)}/{total_chunks} 片，点击重试将断点续传）"
            )

        if not dest_path.is_file() or dest_path.stat().st_size != file_size:
            raise RuntimeError(
                f"下载文件大小校验不一致 ({dest_path.stat().st_size if dest_path.is_file() else 0}/{file_size})"
            )
        return True

    return False
