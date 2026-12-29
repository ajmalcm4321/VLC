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

    async def stream(self, key, start, end, response):
        job = self.active
        if not job or job["id"] != key or job["file_index"] is None:
            raise LookupError("Torrent stream not found or expired.")
        if start < 0 or end < start or end >= job["size"]:
            raise ValueError("Invalid torrent byte range.")

        handle = job["handle"]
        piece_len = job["piece_length"]
        file_offset = job["file_offset"]
        last_piece = (file_offset + end) // piece_len
        deadline = time.monotonic() + PIECE_WAIT_TIMEOUT
        pos = start

        # VLC may keep multiple HTTP range requests open at once. Do not cancel
        # an older request or clear torrent-wide deadlines when another range
        # arrives; each request serves its own bytes and adds piece priorities.
        while pos <= end:
            if self.active is not job:
                raise LookupError("Torrent was stopped while streaming.")

            piece = (file_offset + pos) // piece_len
            if not handle.have_piece(piece):
                handle.set_piece_deadline(piece, CURRENT_PIECE_DEADLINE_MS)

                # Keep the prefetch window small. Large lookahead windows can
                # make libtorrent fetch far beyond what VLC is about to play.
                lookahead_end = min(last_piece, piece + LOOKAHEAD_PIECES)
                for ahead_piece in range(piece + 1, lookahead_end + 1):
                    if not handle.have_piece(ahead_piece):
                        handle.set_piece_deadline(
                            ahead_piece,
                            LOOKAHEAD_DEADLINE_MS
                            + (ahead_piece - piece - 1) * LOOKAHEAD_STEP_MS,
                        )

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

            # libtorrent marks a piece complete just before the file is always
            # immediately readable on every filesystem. Retry briefly rather
            # than spinning forever on an empty read.
            read_deadline = time.monotonic() + READ_WAIT_TIMEOUT
            while True:
                try:
                    data = await asyncio.to_thread(self._read, job["file_path"], pos, amount)
                except FileNotFoundError:
                    data = b""
                if data:
                    break
                if time.monotonic() > read_deadline:
                    raise TimeoutError("Downloaded torrent piece is not readable from disk.")
                await asyncio.sleep(PIECE_POLL_SECONDS)

            await response.write(data)
            pos += len(data)
            deadline = time.monotonic() + PIECE_WAIT_TIMEOUT

    @staticmethod
    def _read(path, offset, amount):
        with open(path, "rb") as f:
            f.seek(offset)
            return f.read(amount)


torrent_manager = TorrentManager()
