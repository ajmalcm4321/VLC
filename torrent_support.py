"""Single-active-torrent streaming helper for the VLC Telegram bot.

Requires the official libtorrent Python bindings. Torrent data is stored only in
Render's ephemeral /tmp directory; it is lost whenever the instance restarts.
"""
import asyncio
import os
import secrets
import shutil
import time
from pathlib import Path
from urllib.parse import urlparse

import aiohttp
import libtorrent as lt

BASE = Path("/tmp/vlc_torrents")
VIDEO_EXTS = {".mkv", ".mp4", ".m4v", ".avi", ".mov", ".webm", ".ts", ".mpg", ".mpeg"}
MAX_TORRENT_BYTES = 5 * 1024 * 1024
METADATA_TIMEOUT = 120
PIECE_WAIT_TIMEOUT = 180
CHUNK_SIZE = 256 * 1024
CURRENT_PIECE_DEADLINE_MS = 100
LOOKAHEAD_DEADLINE_MS = 250
LOOKAHEAD_STEP_MS = 50
LOOKAHEAD_PIECES = 3
PIECE_POLL_SECONDS = 0.05
READ_WAIT_TIMEOUT = 10
REQUEST_PRIORITY_STEP_MS = 1000


class TorrentManager:
    def __init__(self):
        BASE.mkdir(parents=True, exist_ok=True)
        settings = {
            "listen_interfaces": "0.0.0.0:6881",
            "enable_dht": True,
            "enable_lsd": True,
            "enable_upnp": False,
            "enable_natpmp": False,
            "connections_limit": 80,
            "download_rate_limit": 0,
            "upload_rate_limit": 64 * 1024,
        }
        self.session = lt.session(settings)
        self.active = None
        self.lock = asyncio.Lock()

    async def _fetch_torrent_file(self, url):
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError("Torrent URL must use http:// or https://")
        timeout = aiohttp.ClientTimeout(total=30, connect=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(url, allow_redirects=True) as response:
                response.raise_for_status()
                length = response.content_length
                if length and length > MAX_TORRENT_BYTES:
                    raise ValueError("Torrent file is larger than 5 MB.")
                data = await response.content.read(MAX_TORRENT_BYTES + 1)
                if len(data) > MAX_TORRENT_BYTES:
                    raise ValueError("Torrent file is larger than 5 MB.")
                return data

    async def add(self, source, torrent_bytes=None):
        async with self.lock:
            if self.active:
                raise RuntimeError("A torrent is already active. Use /torrentstop first.")
            if not source.startswith("magnet:") and torrent_bytes is None:
                torrent_bytes = await self._fetch_torrent_file(source)

            job_id = secrets.token_urlsafe(12)
            save_path = BASE / job_id
            save_path.mkdir(parents=True, exist_ok=True)

            if source.startswith("magnet:"):
                params = lt.parse_magnet_uri(source)
                params.save_path = str(save_path)
                handle = self.session.add_torrent(params)
            else:
                try:
                    info = lt.torrent_info(lt.bdecode(torrent_bytes))
                except Exception as exc:
                    shutil.rmtree(save_path, ignore_errors=True)
                    raise ValueError("That URL or upload is not a valid .torrent file.") from exc
                handle = self.session.add_torrent({
                    "ti": info,
                    "save_path": str(save_path),
                })

            self.active = {
                "id": job_id,
                "handle": handle,
                "save_path": save_path,
                "file_index": None,
                "file_path": None,
                "filename": None,
                "size": 0,
                "started": time.monotonic(),
                "stream_seq": 0,
                "stream_requests": {},
                "stream_lock": asyncio.Lock(),
            }

        try:
            deadline = time.monotonic() + METADATA_TIMEOUT
            while time.monotonic() < deadline:
                status = handle.status()
                if status.has_metadata:
                    break
                if status.errc.value() != 0:
                    raise RuntimeError(f"Torrent engine: {status.errc.message()} (code {status.errc.value()})")
                await asyncio.sleep(1)
            else:
                raise TimeoutError("Torrent metadata did not arrive within 2 minutes.")

            ti = handle.torrent_file()
            fs = ti.files()
            candidates = []
            for index in range(fs.num_files()):
                name = fs.file_path(index)
                size = fs.file_size(index)
                if size > 0 and Path(name).suffix.lower() in VIDEO_EXTS:
                    candidates.append((size, index, name))
            if not candidates:
                raise ValueError("No supported video file found in this torrent.")
            size, index, name = max(candidates)
            priorities = [0] * fs.num_files()
            priorities[index] = 7
            handle.prioritize_files(priorities)
            job = self.active
            job.update({
                "file_index": index,
                "filename": Path(name).name,
                "size": size,
                "file_path": save_path / name,
                "torrent_name": ti.name(),
                "piece_length": ti.piece_length(),
                "file_offset": fs.file_offset(index),
            })
            return job
        except Exception:
            await self.stop()
            raise

    async def stop(self):
        async with self.lock:
            job, self.active = self.active, None
            if not job:
                return
            try:
                self.session.remove_torrent(job["handle"])
            except Exception:
                pass
            shutil.rmtree(job["save_path"], ignore_errors=True)

    def status(self):
        job = self.active
        if not job:
            return None
        s = job["handle"].status()
        return {
            "name": job.get("torrent_name", "Getting metadata"),
            "progress": float(s.progress) * 100,
            "download_rate": int(s.download_rate),
            "peers": int(s.num_peers),
            "size": int(job.get("size", 0)),
            "filename": job.get("filename"),
        }

    def _apply_stream_priorities(self, job):
        """Rebuild piece deadlines for all live HTTP range requests.

        The newest request gets first priority (useful for seeking), while older
        requests stay scheduled rather than being cancelled. The union is small
        because each request only contributes its current piece and lookahead.
        """
        handle = job["handle"]
        handle.clear_piece_deadlines()
        priorities = {}

        requests = sorted(
            job["stream_requests"].values(),
            key=lambda item: item["sequence"],
            reverse=True,
        )
        for rank, request in enumerate(requests):
            rank_delay = rank * REQUEST_PRIORITY_STEP_MS
            current_piece = request["piece"]
            last_piece = request["last_piece"]

            if not handle.have_piece(current_piece):
                priorities[current_piece] = min(
                    priorities.get(current_piece, float("inf")),
                    CURRENT_PIECE_DEADLINE_MS + rank_delay,
                )

            for distance in range(1, LOOKAHEAD_PIECES + 1):
                piece = current_piece + distance
                if piece > last_piece or handle.have_piece(piece):
                    continue
                deadline = (
                    LOOKAHEAD_DEADLINE_MS
                    + (distance - 1) * LOOKAHEAD_STEP_MS
                    + rank_delay
                )
                priorities[piece] = min(
                    priorities.get(piece, float("inf")),
                    deadline,
                )

        for piece, deadline in sorted(priorities.items(), key=lambda item: item[1]):
            handle.set_piece_deadline(piece, deadline)

    async def _register_stream(self, job, first_piece, last_piece):
        async with job["stream_lock"]:
            if self.active is not job:
                raise LookupError("Torrent was stopped before streaming began.")
            job["stream_seq"] += 1
            stream_id = job["stream_seq"]
            job["stream_requests"][stream_id] = {
                "sequence": stream_id,
                "piece": first_piece,
                "last_piece": last_piece,
            }
            self._apply_stream_priorities(job)
            return stream_id

    async def _update_stream_piece(self, job, stream_id, piece):
        async with job["stream_lock"]:
            request = job["stream_requests"].get(stream_id)
            if request is None or self.active is not job:
                return
            request["piece"] = piece
            self._apply_stream_priorities(job)

    async def _unregister_stream(self, job, stream_id):
        async with job["stream_lock"]:
            job["stream_requests"].pop(stream_id, None)
            if self.active is job:
                self._apply_stream_priorities(job)

    async def stream(self, key, start, end, response):
        job = self.active
        if not job or job["id"] != key or job["file_index"] is None:
            raise LookupError("Torrent stream not found or expired.")
        if start < 0 or end < start or end >= job["size"]:
            raise ValueError("Invalid torrent byte range.")

        handle = job["handle"]
        piece_len = job["piece_length"]
        file_offset = job["file_offset"]
        first_piece = (file_offset + start) // piece_len
        last_piece = (file_offset + end) // piece_len
        stream_id = await self._register_stream(job, first_piece, last_piece)

        deadline = time.monotonic() + PIECE_WAIT_TIMEOUT
        pos = start
        try:
            while pos <= end:
                if self.active is not job:
                    raise LookupError("Torrent was stopped while streaming.")

                piece = (file_offset + pos) // piece_len
                while not handle.have_piece(piece):
                    if self.active is not job:
                        raise LookupError("Torrent was stopped while waiting for a piece.")
                    if time.monotonic() > deadline:
                        raise TimeoutError("Torrent is too slow: required piece did not arrive.")
                    await asyncio.sleep(PIECE_POLL_SECONDS)

                piece_end = min(
                    end + 1,
                    ((file_offset + pos) // piece_len + 1) * piece_len - file_offset,
                )
                amount = min(CHUNK_SIZE, piece_end - pos)

                # Retry briefly if the completed piece is not yet readable.
                read_deadline = time.monotonic() + READ_WAIT_TIMEOUT
                while True:
                    try:
                        data = await asyncio.to_thread(
                            self._read, job["file_path"], pos, amount
                        )
                    except FileNotFoundError:
                        data = b""
                    if data:
                        break
                    if time.monotonic() > read_deadline:
                        raise TimeoutError(
                            "Downloaded torrent piece is not readable from disk."
                        )
                    await asyncio.sleep(PIECE_POLL_SECONDS)

                await response.write(data)
                pos += len(data)
                deadline = time.monotonic() + PIECE_WAIT_TIMEOUT

                if pos <= end:
                    next_piece = (file_offset + pos) // piece_len
                    if next_piece != piece:
                        await self._update_stream_piece(job, stream_id, next_piece)
        finally:
            await self._unregister_stream(job, stream_id)

    @staticmethod
    def _read(path, offset, amount):
        with open(path, "rb") as f:
            f.seek(offset)
            return f.read(amount)


torrent_manager = TorrentManager()
