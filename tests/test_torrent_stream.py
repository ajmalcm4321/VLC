"""Regression tests for torrent byte-range streaming.

These tests use a small fake libtorrent handle so they run without peers or
network access. They exercise the real TorrentManager.stream implementation.
"""
import ast
import asyncio
import importlib
import pathlib
import re
import sys
import tempfile
import types
import unittest

from aiohttp import web


# torrent_support creates its manager at import time, so provide only the
# libtorrent surface needed for construction. Streaming tests inject a fake
# handle directly and never use a real torrent session.
fake_libtorrent = types.ModuleType("libtorrent")
fake_libtorrent.session = lambda settings: object()
sys.modules["libtorrent"] = fake_libtorrent
sys.modules.pop("torrent_support", None)
torrent_support = importlib.import_module("torrent_support")


class FakeHandle:
    def __init__(self, available=None):
        self.available = set(available or ())
        self.deadlines = []
        self.current_deadlines = {}
        self.deadline_snapshots = []

    def have_piece(self, index):
        return index in self.available

    def set_piece_deadline(self, index, deadline):
        self.deadlines.append((index, deadline))
        self.current_deadlines[index] = deadline

    def clear_piece_deadlines(self):
        self.deadline_snapshots.append(dict(self.current_deadlines))
        self.current_deadlines.clear()


class MemoryResponse:
    def __init__(self):
        self.body = bytearray()

    async def write(self, data):
        self.body.extend(data)


def make_manager(path, data_size, piece_length, handle, file_offset=0):
    manager = torrent_support.TorrentManager.__new__(torrent_support.TorrentManager)
    manager.active = {
        "id": "test-job",
        "handle": handle,
        "file_index": 0,
        "file_path": path,
        "size": data_size,
        "piece_length": piece_length,
        "file_offset": file_offset,
        "stream_seq": 0,
        "stream_requests": {},
        "stream_lock": asyncio.Lock(),
    }
    return manager


class TorrentStreamTests(unittest.IsolatedAsyncioTestCase):
    async def test_two_concurrent_vlc_ranges_both_finish(self):
        data = bytes(range(200))
        with tempfile.TemporaryDirectory() as folder:
            path = pathlib.Path(folder) / "video.mp4"
            path.write_bytes(data)
            handle = FakeHandle(available={0})
            manager = make_manager(path, len(data), 1024, handle)
            first = MemoryResponse()
            second = MemoryResponse()

            first_task = asyncio.create_task(manager.stream("test-job", 0, 99, first))
            await asyncio.sleep(0.01)
            second_task = asyncio.create_task(manager.stream("test-job", 100, 199, second))
            await asyncio.gather(first_task, second_task)

        self.assertEqual(bytes(first.body), data[:100])
        self.assertEqual(bytes(second.body), data[100:])

    async def test_missing_piece_waits_and_schedules_small_lookahead(self):
        data = bytes((i % 251 for i in range(1024)))
        with tempfile.TemporaryDirectory() as folder:
            path = pathlib.Path(folder) / "video.mp4"
            path.write_bytes(data)
            handle = FakeHandle()
            manager = make_manager(path, len(data), 256, handle)
            response = MemoryResponse()

            async def finish_download():
                await asyncio.sleep(0.12)
                handle.available.update({0, 1, 2, 3})

            download = asyncio.create_task(finish_download())
            await manager.stream("test-job", 0, len(data) - 1, response)
            await download

        self.assertEqual(bytes(response.body), data)
        self.assertIn((0, torrent_support.CURRENT_PIECE_DEADLINE_MS), handle.deadlines)
        self.assertIn((1, torrent_support.LOOKAHEAD_DEADLINE_MS), handle.deadlines)
        self.assertIn(
            (2, torrent_support.LOOKAHEAD_DEADLINE_MS + torrent_support.LOOKAHEAD_STEP_MS),
            handle.deadlines,
        )
        self.assertIn(
            (3, torrent_support.LOOKAHEAD_DEADLINE_MS + 2 * torrent_support.LOOKAHEAD_STEP_MS),
            handle.deadlines,
        )
        self.assertLessEqual(
            max(index for index, _ in handle.deadlines),
            torrent_support.LOOKAHEAD_PIECES,
        )

    async def test_new_seek_gets_priority_without_cancelling_old_range(self):
        data = bytes((i % 251 for i in range(1024)))
        with tempfile.TemporaryDirectory() as folder:
            path = pathlib.Path(folder) / "video.mp4"
            path.write_bytes(data)
            handle = FakeHandle()
            manager = make_manager(path, len(data), 256, handle)
            first = MemoryResponse()
            second = MemoryResponse()

            first_task = asyncio.create_task(manager.stream("test-job", 0, 255, first))
            await asyncio.sleep(0.03)
            second_task = asyncio.create_task(manager.stream("test-job", 768, 1023, second))
            await asyncio.sleep(0.03)

            # The new seek (piece 3) is first, but the older request (piece 0)
            # remains in the deadline set instead of being discarded.
            self.assertEqual(handle.current_deadlines.get(3), torrent_support.CURRENT_PIECE_DEADLINE_MS)
            self.assertEqual(
                handle.current_deadlines.get(0),
                torrent_support.CURRENT_PIECE_DEADLINE_MS + torrent_support.REQUEST_PRIORITY_STEP_MS,
            )

            handle.available.update({0, 3})
            await asyncio.gather(first_task, second_task)

        self.assertEqual(bytes(first.body), data[:256])
        self.assertEqual(bytes(second.body), data[768:])

    async def test_stream_honours_nonzero_file_offset_and_requested_range(self):
        data = bytes((i % 251 for i in range(1024)))
        with tempfile.TemporaryDirectory() as folder:
            path = pathlib.Path(folder) / "video.mp4"
            path.write_bytes(data)
            handle = FakeHandle(available={2, 3, 4})
            manager = make_manager(path, len(data), 256, handle, file_offset=512)
            response = MemoryResponse()
            await manager.stream("test-job", 100, 599, response)

        self.assertEqual(bytes(response.body), data[100:600])


def load_parse_range():
    source_path = pathlib.Path(__file__).resolve().parents[1] / "main_cloud.py"
    tree = ast.parse(source_path.read_text(encoding="utf-8"), filename=str(source_path))
    function = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "parse_range"
    )
    module = ast.Module(body=[function], type_ignores=[])
    namespace = {"re": re, "web": web}
    exec(compile(module, str(source_path), "exec"), namespace)
    return namespace["parse_range"]


class RangeParsingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.parse_range = staticmethod(load_parse_range())

    def test_full_range(self):
        self.assertEqual(self.parse_range(None, 100), (0, 99, 200))

    def test_explicit_range(self):
        self.assertEqual(self.parse_range("bytes=10-19", 100), (10, 19, 206))

    def test_open_ended_range(self):
        self.assertEqual(self.parse_range("bytes=90-", 100), (90, 99, 206))

    def test_suffix_range(self):
        self.assertEqual(self.parse_range("bytes=-10", 100), (90, 99, 206))

    def test_multi_range_is_rejected(self):
        with self.assertRaises(web.HTTPRequestRangeNotSatisfiable):
            self.parse_range("bytes=1-2,4-5", 100)

    def test_unsatisfiable_range_is_rejected(self):
        with self.assertRaises(web.HTTPRequestRangeNotSatisfiable):
            self.parse_range("bytes=100-", 100)


if __name__ == "__main__":
    unittest.main()
