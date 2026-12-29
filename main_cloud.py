import asyncio
import inspect
import io
import json
import logging
import mimetypes
import os
import re
import secrets
import time
from collections import OrderedDict
from pathlib import Path
from urllib.parse import quote

import telethon.errors as tg_errors
from aiohttp import web
from telethon import TelegramClient
from telethon.sessions import StringSession
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from torrent_support import torrent_manager

from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

try:
    from aiohttp.client_exceptions import ClientConnectionResetError
except Exception:
    ClientConnectionResetError = ConnectionResetError

DISCONNECT_ERRORS = (
    ConnectionResetError,
    ClientConnectionResetError,
    BrokenPipeError,
    asyncio.CancelledError,
)

FILE_REF_ERRORS = tuple(e for e in (
    getattr(tg_errors, "FileReferenceExpiredError", None),
    getattr(tg_errors, "FileReferenceInvalidError", None),
) if e is not None)

# ---------------- CONFIG ----------------
BASE_DIR = Path(__file__).resolve().parent
CONFIG = {}
cfg_path = BASE_DIR / "config.json"
if cfg_path.exists():
    CONFIG = json.loads(cfg_path.read_text(encoding="utf-8"))

BOT_TOKEN = os.environ.get("BOT_TOKEN") or CONFIG.get("BOT_TOKEN")
TORRENT_TEST_MODE = os.environ.get("TORRENT_TEST_MODE", "").strip().lower() in ("1", "true", "yes")
API_ID_RAW = os.environ.get("API_ID") or CONFIG.get("API_ID")
API_HASH = os.environ.get("API_HASH") or CONFIG.get("API_HASH")
API_ID = int(API_ID_RAW) if API_ID_RAW else None
if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN environment variable is required.")
if not TORRENT_TEST_MODE and (not API_ID or not API_HASH):
    raise RuntimeError("API_ID and API_HASH are required outside TORRENT_TEST_MODE.")
STRING_SESSION = os.environ.get("STRING_SESSION", "").strip()

LISTEN_HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", "8765"))
PUBLIC_HOST = os.environ.get("PUBLIC_HOST", "").strip()

KB = 1024
MB = 1024 * 1024

SMALL_CHUNK = 256 * KB
CDN_CHUNK = 512 * KB
CDN_THRESHOLD = 10 * MB

WORKERS_SMALL = 4
WORKERS_CDN = 6
GLOBAL_TG_LIMIT = 10
CACHE_LIMIT = 48 * MB

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
for noisy in ("httpx", "httpcore", "telegram"):
    logging.getLogger(noisy).setLevel(logging.WARNING)
log = logging.getLogger("vlc-bot")

if STRING_SESSION:
    session_obj = StringSession(STRING_SESSION)
else:
    session_obj = str(BASE_DIR / "vlc_user")

client = TelegramClient(
    session_obj,
    API_ID or 0,
    API_HASH or "torrent-test-mode-disabled",
    use_ipv6=False,
    connection_retries=5,
    request_retries=5,
    retry_delay=1,
    timeout=30,
    auto_reconnect=True,
)

streams = {}
bot_entity = None

chunk_cache = OrderedDict()
cache_bytes = 0

TG_SEM = None
REFRESH_LOCK = None


def public_base_url():
    render_url = os.environ.get("RENDER_EXTERNAL_URL", "").strip()
    if render_url:
        return render_url.rstrip("/")
    if PUBLIC_HOST:
        h = PUBLIC_HOST.rstrip("/")
        if not h.startswith("http://") and not h.startswith("https://"):
            h = "https://" + h
        return h
    return f"http://127.0.0.1:{PORT}"


# ---------------- CACHE HELPERS ----------------
def cache_get(key, idx):
    k = (key, idx)
    data = chunk_cache.get(k)
    if data is not None:
        chunk_cache.move_to_end(k)
    return data


def cache_put(key, idx, data):
    global cache_bytes
    if not data:
        return
    k = (key, idx)
    old = chunk_cache.get(k)
    if old is not None:
        if len(data) > len(old):
            chunk_cache[k] = data
            cache_bytes += len(data) - len(old)
            chunk_cache.move_to_end(k)
        return
    chunk_cache[k] = data
    cache_bytes += len(data)
    while cache_bytes > CACHE_LIMIT and chunk_cache:
        _, evicted = chunk_cache.popitem(last=False)
        cache_bytes -= len(evicted)


# ---------------- FILE HELPERS ----------------
def sanitize_filename(name, fallback="media.bin"):
    if not name:
        return fallback
    name = name.replace("\\", "_").replace("/", "_").strip()
    name = re.sub(r"[^A-Za-z0-9._ -]", "_", name)
    return name[:150] or fallback


def guess_ext(mime):
    if not mime:
        return ".bin"
    if "matroska" in mime:
        return ".mkv"
    if "mp4" in mime:
        return ".mp4"
    if "webm" in mime:
        return ".webm"
    if "mpeg" in mime and "audio" in mime:
        return ".mp3"
    if "pdf" in mime:
        return ".pdf"
    return mimetypes.guess_extension(mime) or ".bin"


def msg_file_info(m):
    if not m or not getattr(m, "media", None):
        return None

    doc = getattr(m, "document", None)
    f = getattr(m, "file", None)

    size = None
    if doc is not None and getattr(doc, "size", None):
        size = doc.size
    elif f is not None and getattr(f, "size", None):
        size = f.size

    name = getattr(f, "name", None) if f else None
    mime = getattr(f, "mime_type", None) if f else None

    if doc is not None:
        if not mime:
            mime = getattr(doc, "mime_type", None)
        if not name:
            for attr in getattr(doc, "attributes", []) or []:
                fn = getattr(attr, "file_name", None)
                if fn:
                    name = fn
                    break

    if not size:
        return None
    return m.media, size, name, mime


def make_iter_download(media_obj, offset, stride, request_size, file_size):
    params = inspect.signature(client.iter_download).parameters
    kwargs = {
        "offset": offset,
        "stride": stride,
        "request_size": request_size,
        "file_size": file_size,
    }
    if "chunk_size" in params:
        kwargs["chunk_size"] = request_size
    return client.iter_download(media_obj, **kwargs)


# ---------------- TELEGRAM LOOKUP ----------------
async def find_telethon_message(ptb_msg):
    mid = ptb_msg.message_id
    media = ptb_msg.document or ptb_msg.video or ptb_msg.audio
    expected_size = getattr(media, "file_size", None) if media else None

    for attempt in range(3):
        try:
            m = await client.get_messages(bot_entity, ids=mid)
            if m and msg_file_info(m):
                log.info("Found media by exact msg_id=%s", mid)
                return m
        except Exception as e:
            log.warning("Exact lookup %s failed: %s", attempt + 1, e)
        await asyncio.sleep(0.3)

    log.info("Scanning recent bot messages for media...")
    candidates = []
    async for m in client.iter_messages(bot_entity, limit=20):
        info = msg_file_info(m)
        if not info:
            continue
        _, size, _, _ = info
        if expected_size and size == expected_size:
            log.info("Matched by size msg_id=%s size=%s", m.id, size)
            return m
        candidates.append(m)

    if candidates:
        log.info("Using newest media msg_id=%s", candidates[0].id)
        return candidates[0]
    return None


# ---------------- BOT HANDLERS ----------------
async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text(
        "Forward or send a video/audio/document for a VLC link.\n"
        "Send a magnet link, .torrent file, or direct .torrent URL to stream a torrent.\n"
        "Use /torrentstatus and /torrentstop to manage the single active torrent."
    )


async def receive_file(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    if not msg or not (msg.document or msg.video or msg.audio):
        return
    if msg.document and (msg.document.file_name or "").lower().endswith(".torrent"):
        return

    try:
        log.info("Bot received media message_id=%s", msg.message_id)
        original = await find_telethon_message(msg)
        info = msg_file_info(original)

        if not info:
            raise RuntimeError(
                "User account could not access this media. "
                "If the source channel has 'Restrict Saving Content', Telegram blocks it."
            )

        media_obj, size, name, mime = info
        mime = mime or mimetypes.guess_type(name or "")[0] or "application/octet-stream"
        fallback = f"media_{original.id}{guess_ext(mime)}"
        filename = sanitize_filename(name, fallback=fallback)

        chunk = CDN_CHUNK if size >= CDN_THRESHOLD else SMALL_CHUNK
        key = secrets.token_urlsafe(16)

        streams[key] = {
            "media": media_obj,
            "size": size,
            "filename": filename,
            "mime": mime,
            "chunk": chunk,
            "msg_id": original.id,
        }

        qname = quote(filename, safe="")
        base = public_base_url()
        direct_url = f"{base}/stream/{key}/{qname}"
        play_url = f"{base}/play/{key}"

        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("▶ Open in VLC", url=play_url)]
        ])

        warn = ""
        if size > 2 * 1024 * MB:
            warn = (
                "\n⚠️ File is over 2 GB. Requires Telegram Premium / updated Telethon "
                "for access past 2 GB."
            )

        await msg.reply_text(
            f"✅ Media ready\n"
            f"📄 {filename}\n"
            f"📦 {size / MB:.2f} MB\n\n"
            f"Copy into VLC → Network Stream:\n{direct_url}{warn}",
            reply_markup=keyboard,
        )
        log.info("Stream ready key=%s file=%s size=%s chunk=%s", key, filename, size, chunk)

        try:
            m3u_bytes = f"#EXTM3U\n#EXTINF:-1,{filename}\n{direct_url}\n".encode("utf-8")
            await msg.reply_document(
                document=io.BytesIO(m3u_bytes),
                filename="Open_in_VLC.m3u",
                caption="Tap this file → Open with VLC"
            )
        except Exception as e:
            log.warning("Could not send m3u file: %s", e)

    except Exception as e:
        log.exception("FILE RETRIEVAL ERROR")
        await msg.reply_text(f"❌ Error: {type(e).__name__}: {e}")


# ---------------- TORRENT HANDLERS ----------------
async def receive_torrent_document(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    doc = msg.document if msg else None
    if not doc or not (doc.file_name or "").lower().endswith(".torrent"):
        return
    try:
        if doc.file_size and doc.file_size > 5 * MB:
            raise ValueError("Torrent file must be 5 MB or smaller.")
        tg_file = await context.bot.get_file(doc.file_id)
        data = bytes(await tg_file.download_as_bytearray())
        job = await torrent_manager.add("uploaded.torrent", data)
        await send_torrent_ready(msg, job)
    except Exception as exc:
        log.exception("TORRENT UPLOAD ERROR")
        await msg.reply_text(f"❌ Torrent error: {type(exc).__name__}: {exc}")


async def receive_torrent_link(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    source = (msg.text or "").strip() if msg else ""
    if not (source.lower().startswith("magnet:?") or source.lower().startswith(("http://", "https://"))):
        return
    try:
        job = await torrent_manager.add(source)
        await send_torrent_ready(msg, job)
    except Exception as exc:
        log.exception("TORRENT LINK ERROR")
        await msg.reply_text(f"❌ Torrent error: {type(exc).__name__}: {exc}")


async def send_torrent_ready(msg, job):
    base = public_base_url()
    stream_url = f"{base}/torrent/{job['id']}/{quote(job['filename'], safe='')}"
    play_url = f"{base}/torrent-play/{job['id']}"
    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("▶ Open torrent in VLC", url=play_url)]
    ])
    await msg.reply_text(
        f"✅ Torrent added\n"
        f"📁 {job['torrent_name']}\n"
        f"🎬 {job['filename']}\n"
        f"📦 {job['size'] / MB:.1f} MB\n\n"
        f"Streaming URL (downloads as you watch):\n{stream_url}\n\n"
        f"Only one torrent can be active at a time. Use /torrentstop when finished.",
        reply_markup=keyboard,
    )


async def torrent_status_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    status = torrent_manager.status()
    if not status:
        await update.effective_message.reply_text("No active torrent.")
        return
    await update.effective_message.reply_text(
        f"🎬 {status['filename'] or status['name']}\n"
        f"Progress: {status['progress']:.1f}%\n"
        f"Download: {status['download_rate'] / 1024:.1f} KB/s\n"
        f"Peers: {status['peers']}\n"
        f"Selected file: {status['size'] / MB:.1f} MB"
    )


async def torrent_stop_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await torrent_manager.stop()
    await update.effective_message.reply_text("Torrent stopped and temporary data cleared.")


async def torrent_stream(request: web.Request):
    key = request.match_info["key"]
    job = torrent_manager.active
    if not job or job["id"] != key or job["file_index"] is None:
        raise web.HTTPNotFound(text="Torrent stream not found or expired.")
    size = job["size"]
    start, end, status = parse_range(request.headers.get("Range"), size)
    mime = mimetypes.guess_type(job["filename"])[0] or "application/octet-stream"
    headers = {
        "Content-Type": mime,
        "Content-Length": str(end - start + 1),
        "Accept-Ranges": "bytes",
        "Content-Disposition": f'inline; filename="{job["filename"]}"',
        "Cache-Control": "no-store",
    }
    if status == 206:
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"
    if request.method == "HEAD":
        return web.Response(status=status, headers=headers)
    response = web.StreamResponse(status=status, headers=headers)
    try:
        await response.prepare(request)
        await torrent_manager.stream(key, start, end, response)
        await response.write_eof()
    except asyncio.CancelledError:
        log.info("Torrent stream cancelled key=%s", key)
        raise
    except (ConnectionResetError, ClientConnectionResetError, BrokenPipeError):
        log.info("Torrent player disconnected key=%s", key)
    except Exception:
        log.exception("TORRENT STREAM ERROR key=%s", key)
        # Headers may already have been sent with a Content-Length. Close the
        # connection instead of letting the client treat a partial body as OK.
        response.force_close()
    return response


async def torrent_play_page(request: web.Request):
    key = request.match_info["key"]
    job = torrent_manager.active
    if not job or job["id"] != key:
        raise web.HTTPNotFound(text="Torrent stream not found or expired.")
    base = public_base_url()
    direct = f"{base}/torrent/{key}/{quote(job['filename'], safe='')}"
    host = base.split("://", 1)[-1].rstrip("/")
    html = f"""<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>Open in VLC</title></head><body style="font-family:sans-serif;background:#111;color:#fff;padding:20px">
    <h3>{job['filename']}</h3><p>Streaming while torrent downloads.</p>
    <a style="display:block;padding:16px;background:#f60;color:white;border-radius:8px;text-align:center"
    href="intent://{host}/torrent/{key}/{quote(job['filename'], safe='')}#Intent;scheme=https;package=org.videolan.vlc;type=video/*;end">Open in VLC</a>
    <p><a style="color:#8cf" href="{direct}">Direct stream</a></p></body></html>"""
    return web.Response(text=html, content_type="text/html")


# ---------------- HTTP STREAMING ----------------
def parse_range(range_header, size):
    if not range_header:
        return 0, size - 1, 200

    m = re.fullmatch(r"bytes=(\d*)-(\d*)", range_header.strip())
    if not m:
        raise web.HTTPRequestRangeNotSatisfiable(
            headers={"Content-Range": f"bytes */{size}"}
        )

    first, last = m.groups()
    if first == "" and last == "":
        raise web.HTTPRequestRangeNotSatisfiable(
            headers={"Content-Range": f"bytes */{size}"}
        )

    if first == "":
        suffix = int(last)
        if suffix <= 0:
            raise web.HTTPRequestRangeNotSatisfiable(
                headers={"Content-Range": f"bytes */{size}"}
            )
        start = max(0, size - suffix)
        end = size - 1
    else:
        start = int(first)
        end = min(int(last), size - 1) if last else size - 1

    if start >= size or start > end:
        raise web.HTTPRequestRangeNotSatisfiable(
            headers={"Content-Range": f"bytes */{size}"}
        )
    return start, end, 206


async def stream_file(request: web.Request):
    key = request.match_info["key"]
    item = streams.get(key)
    if not item:
        raise web.HTTPNotFound(text="Stream not found or expired.")

    size = item["size"]
    mime = item["mime"]
    filename = item["filename"]
    chunk = item["chunk"]

    start, end, status = parse_range(request.headers.get("Range"), size)
    content_length = end - start + 1

    headers = {
        "Content-Type": mime,
        "Content-Length": str(content_length),
        "Accept-Ranges": "bytes",
        "Content-Disposition": f'inline; filename="{filename}"',
        "Cache-Control": "no-store",
    }
    if status == 206:
        headers["Content-Range"] = f"bytes {start}-{end}/{size}"

    if request.method == "HEAD":
        return web.Response(status=status, headers=headers)

    response = web.StreamResponse(status=status, headers=headers)
    try:
        await response.prepare(request)
    except DISCONNECT_ERRORS:
        log.info("Player disconnected before headers key=%s", key)
        return response

    started = time.monotonic()
    remaining = content_length
    sent = 0

    base_idx = start // chunk
    skip_left = start - base_idx * chunk
    end_idx = end // chunk

    async def write_data(data):
        nonlocal remaining, skip_left, sent
        if not data:
            return False
        if skip_left:
            if len(data) <= skip_left:
                skip_left -= len(data)
                return False
            data = data[skip_left:]
            skip_left = 0
        if len(data) > remaining:
            data = data[:remaining]
        if data:
            await response.write(data)
            remaining -= len(data)
            sent += len(data)
        return remaining <= 0

    cached_prefix = 0
    while (
        base_idx + cached_prefix <= end_idx
        and cache_get(key, base_idx + cached_prefix) is not None
    ):
        cached_prefix += 1

    if cached_prefix > 0:
        try:
            for abs_idx in range(base_idx, base_idx + cached_prefix):
                data = cache_get(key, abs_idx) or b""
                if await write_data(data):
                    break
        except DISCONNECT_ERRORS:
            log.info("Player disconnected (cache prefix) key=%s", key)
            return response

        if remaining <= 0:
            try:
                await response.write_eof()
            except DISCONNECT_ERRORS:
                pass
            elapsed = time.monotonic() - started
            speed = (sent / MB) / elapsed if elapsed > 0 else 0
            log.info(
                "Served fully from cache key=%s range=%s-%s in %.2fs (%.2f MB/s)",
                key, start, end, elapsed, speed,
            )
            return response

    start_chunk_idx = base_idx + cached_prefix
    total_chunks = end_idx - start_chunk_idx + 1

    if total_chunks <= 0:
        try:
            await response.write_eof()
        except DISCONNECT_ERRORS:
            pass
        return response

    if total_chunks <= 2:
        workers = 1
    else:
        workers = WORKERS_CDN if chunk == CDN_CHUNK else WORKERS_SMALL
        workers = max(1, min(workers, total_chunks))

    rounded_size = ((size + chunk - 1) // chunk) * chunk

    log.info(
        "Stream start key=%s range=%s-%s size=%s start_chunk=%s chunks=%s "
        "chunk=%s workers=%s cached_prefix=%s",
        key, start, end, size, start_chunk_idx, total_chunks,
        chunk, workers, cached_prefix,
    )

    queues = [asyncio.Queue(maxsize=1) for _ in range(workers)]
    worker_stats = [
        {"chunks": 0, "bytes": 0, "fetch_seconds": 0.0, "max_fetch_seconds": 0.0}
        for _ in range(workers)
    ]
    queue_wait_seconds = 0.0
    write_seconds = 0.0

    async def worker(k):
        idx = k
        gen = None
        stats = worker_stats[k]

        def open_gen(off):
            nonlocal gen
            if gen is not None:
                asyncio.create_task(gen.aclose())
            gen = make_iter_download(
                item["media"],
                off,
                workers * chunk,
                chunk,
                rounded_size,
            )

        open_gen((start_chunk_idx + idx) * chunk)

        try:
            while idx < total_chunks:
                data = None
                err = None

                for attempt in range(3):
                    try:
                        await TG_SEM.acquire()
                        fetch_started = time.monotonic()
                        try:
                            data = await gen.__anext__()
                        finally:
                            stats["fetch_seconds"] += time.monotonic() - fetch_started
                            TG_SEM.release()
                        if data:
                            fetch_elapsed = time.monotonic() - fetch_started
                            stats["chunks"] += 1
                            stats["bytes"] += len(data)
                            stats["max_fetch_seconds"] = max(
                                stats["max_fetch_seconds"], fetch_elapsed
                            )
                        break
                    except StopAsyncIteration:
                        data = b""
                        break
                    except FILE_REF_ERRORS:
                        log.warning(
                            "File reference expired key=%s idx=%s — refreshing",
                            key, idx,
                        )
                        async with REFRESH_LOCK:
                            m_new = await client.get_messages(
                                bot_entity, ids=item["msg_id"]
                            )
                            info_new = msg_file_info(m_new)
                            if info_new:
                                item["media"] = info_new[0]
                        open_gen((start_chunk_idx + idx) * chunk)
                        await asyncio.sleep(0.5)
                    except asyncio.CancelledError:
                        raise
                    except Exception as e:
                        if attempt < 2:
                            log.warning(
                                "Chunk fetch retry key=%s idx=%s attempt=%s: %s",
                                key, idx, attempt + 1, e,
                            )
                            await asyncio.sleep(0.5)
                            open_gen((start_chunk_idx + idx) * chunk)
                        else:
                            err = e
                            break

                if err is not None:
                    await queues[k].put((idx, None, err))
                    return

                abs_idx = start_chunk_idx + idx
                if data:
                    cache_put(key, abs_idx, data)

                await queues[k].put((idx, data, None))
                idx += workers

        except asyncio.CancelledError:
            pass
        finally:
            if gen is not None:
                try:
                    await gen.aclose()
                except Exception:
                    pass
            elapsed_fetch = stats["fetch_seconds"]
            avg_fetch = elapsed_fetch / stats["chunks"] if stats["chunks"] else 0
            log.info(
                "Stream worker key=%s worker=%s chunks=%s bytes=%.2fMB "
                "fetch_total=%.2fs fetch_avg=%.3fs fetch_max=%.3fs",
                key, k, stats["chunks"], stats["bytes"] / MB,
                elapsed_fetch, avg_fetch, stats["max_fetch_seconds"],
            )

    tasks = [asyncio.create_task(worker(k)) for k in range(workers)]

    try:
        for i in range(total_chunks):
            k = i % workers
            queue_started = time.monotonic()
            _, data, err = await queues[k].get()
            queue_wait_seconds += time.monotonic() - queue_started
            if err is not None:
                log.error(
                    "STREAM ERROR key=%s chunk=%s abs_chunk=%s: %s: %s",
                    key, i, start_chunk_idx + i, type(err).__name__, err,
                )
                break
            write_started = time.monotonic()
            if await write_data(data or b""):
                write_seconds += time.monotonic() - write_started
                break
            write_seconds += time.monotonic() - write_started

        if remaining <= 0:
            await response.write_eof()

        elapsed = time.monotonic() - started
        speed = (sent / MB) / elapsed if elapsed > 0 else 0
        log.info(
            "Stream done key=%s sent=%.2fMB/%.2fMB in %.2fs (%.2f MB/s) "
            "queue_wait=%.2fs response_write=%.2fs",
            key, sent / MB, content_length / MB, elapsed, speed,
            queue_wait_seconds, write_seconds,
        )
        if remaining > 0:
            log.warning("Stream ended early key=%s missing=%s bytes", key, remaining)

    except DISCONNECT_ERRORS:
        log.info("Player disconnected key=%s", key)
    except Exception:
        log.exception("STREAM ERROR key=%s", key)
    finally:
        for t in tasks:
            if not t.done():
                t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    return response


async def play_page(request: web.Request):
    key = request.match_info["key"]
    item = streams.get(key)
    if not item:
        raise web.HTTPNotFound(text="Stream not found or expired.")

    base = public_base_url()
    scheme = "https" if base.startswith("https://") else "http"
    host = base.split("://", 1)[1].rstrip("/")
    filename = item["filename"]
    qname = quote(filename, safe="")
    mime = item["mime"]
    direct = f"{base}/stream/{key}/{qname}"

    intent_type = "video/*" if mime.startswith("video") else (
        "audio/*" if mime.startswith("audio") else "*/*"
    )
    intent = (
        f"intent://{host}/stream/{key}/{qname}"
        f"#Intent;scheme={scheme};package=org.videolan.vlc;"
        f"type={intent_type};end"
    )
    vlc_link = f"vlc://{direct}"

    player = ""
    if mime.startswith("video"):
        player = f'<video controls autoplay playsinline src="{direct}"></video>'
    elif mime.startswith("audio"):
        player = f'<audio controls autoplay src="{direct}"></audio>'

    html = f"""<!doctype html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>▶ {filename}</title>
<style>
body {{ font-family: sans-serif; padding: 16px; background: #111; color: #eee; text-align: center; }}
video, audio {{ width: 100%; max-height: 60vh; background: #000; border-radius: 8px; margin-bottom: 12px; }}
h2 {{ font-size: 16px; word-break: break-word; }}
a.btn {{ display: block; padding: 14px; margin: 10px 0; text-align: center;
         background: #ff6600; color: #fff; text-decoration: none; border-radius: 10px;
         font-weight: bold; font-size: 16px; }}
a.alt {{ background: #2b6cb0; }}
button.copy {{ width: 100%; padding: 12px; margin: 8px 0; background: #2f855a;
               color: #fff; border: none; border-radius: 8px; font-weight: bold; }}
code {{ display: block; padding: 10px; background: #222; word-break: break-all;
        border-radius: 6px; font-size: 12px; text-align: left; }}
</style>
</head>
<body>
<h2>▶ {filename}</h2>
<p>{item['size'] / MB:.2f} MB</p>
{player}
<a class="btn" href="{intent}">▶ Open in VLC (use external browser)</a>
<a class="btn alt" href="{vlc_link}">▶ Try vlc:// Link</a>
<button class="copy" onclick="navigator.clipboard.writeText('{direct}')">Copy Stream URL</button>
<code>{direct}</code>
</body>
</html>"""
    return web.Response(text=html, content_type="text/html")


async def health(request: web.Request):
    return web.Response(text="ok")


async def start_server():
    app = web.Application()
    app.router.add_get("/health", health)
    app.router.add_route("GET", "/torrent/{key}/{filename}", torrent_stream)
    app.router.add_route("HEAD", "/torrent/{key}/{filename}", torrent_stream)
    app.router.add_get("/torrent-play/{key}", torrent_play_page)
    app.router.add_get("/stream/{key}", stream_file)
    app.router.add_get("/stream/{key}/{filename}", stream_file)
    app.router.add_get("/play/{key}", play_page)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, LISTEN_HOST, PORT)
    await site.start()
    log.info("Streaming server listening on %s:%s", LISTEN_HOST, PORT)
    return runner


# ---------------- MAIN ----------------
async def main():
    global bot_entity, TG_SEM, REFRESH_LOCK

    TG_SEM = asyncio.Semaphore(GLOBAL_TG_LIMIT)
    REFRESH_LOCK = asyncio.Lock()

    if not TORRENT_TEST_MODE:
        log.info("Connecting Telegram user account...")
        await client.start()
        log.info("User account connected.")

    application = Application.builder().token(BOT_TOKEN).build()
    if not TORRENT_TEST_MODE:
        bot_info = await application.bot.get_me()
        try:
            bot_entity = await client.get_entity(bot_info.id)
        except Exception:
            bot_entity = await client.get_entity(bot_info.username)
        log.info(
            "Bot entity resolved: id=%s username=%s",
            bot_entity.id,
            getattr(bot_entity, "username", None),
        )

    application.add_handler(CommandHandler("start", start_cmd))
    application.add_handler(CommandHandler("help", start_cmd))
    application.add_handler(CommandHandler("torrentstatus", torrent_status_cmd))
    application.add_handler(CommandHandler("torrentstop", torrent_stop_cmd))
    application.add_handler(MessageHandler(filters.Document.ALL, receive_torrent_document), group=-1)
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, receive_torrent_link))
    if not TORRENT_TEST_MODE:
        application.add_handler(
            MessageHandler(filters.Document.ALL | filters.VIDEO | filters.AUDIO, receive_file)
        )

    await application.initialize()
    await application.start()
    await application.updater.start_polling()
    runner = await start_server()

    log.info("BOT READY. torrent_test_mode=%s", TORRENT_TEST_MODE)

    try:
        await asyncio.Event().wait()
    finally:
        log.info("Shutting down...")
        await application.updater.stop()
        await application.stop()
        await application.shutdown()
        await runner.cleanup()
        await torrent_manager.stop()
        if not TORRENT_TEST_MODE:
            await client.disconnect()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Bot stopped.")
