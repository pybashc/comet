import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from comet.services import dmm_ingester as dmm
from comet.services.dmm_ingester import extract_zip_sync, process_file_sync


class DmmRetryTests(unittest.IsolatedAsyncioTestCase):
    def test_retry_after_respects_date_and_fallback(self):
        with patch.object(dmm.time, "time", return_value=100.5):
            self.assertEqual(dmm._retry_delay("Thu, 01 Jan 1970 00:05:00 GMT", 60), 200)
        self.assertEqual(dmm._retry_delay("invalid", 120), 120)
        self.assertEqual(dmm._retry_delay(None, 240), 240)
        self.assertEqual(dmm._retry_delay("1", 60), 60)

    async def test_archive_rate_limit_retries_after_lock_release(self):
        ingester = dmm.DMMIngester()
        ingester.is_running = True
        session = MagicMock()
        response = session.get.return_value.__aenter__.return_value
        response.status = 429
        response.headers = {"Retry-After": "90"}
        lock = AsyncMock()
        lock.acquire.return_value = True
        delays = []

        async def run(operation):
            return await operation

        async def sleep(delay):
            delays.append(delay)
            self.assertEqual(lock.release.await_count, len(delays))
            if len(delays) == 2:
                ingester.is_running = False

        lock.run.side_effect = run
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(dmm, "TEMP_DIR", str(Path(tmp) / "dmm")),
            patch.object(dmm, "DistributedLock", return_value=lock),
            patch.object(dmm.http_client_manager, "get_session", return_value=session),
            patch.object(dmm.asyncio, "sleep", side_effect=sleep),
        ):
            await ingester._run_continuous()
        self.assertEqual(delays, [90, 120])
        self.assertEqual(session.get.call_count, 2)


class DmmArchiveTests(unittest.TestCase):
    def test_hashlist_decode_distinguishes_retryable_failure_from_valid_empty(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.assertIsNone(process_file_sync(root / "missing.html"))

            irrelevant = root / "irrelevant.html"
            irrelevant.write_text("no hashlist here")
            self.assertEqual(process_file_sync(irrelevant), [])

            hashlist = root / "hashlist.html"
            hashlist.write_text('hashlist#payload"')
            with patch(
                "comet.services.dmm_ingester.decompressFromEncodedURIComponent",
                return_value=None,
            ):
                self.assertIsNone(process_file_sync(hashlist))
            with patch(
                "comet.services.dmm_ingester.decompressFromEncodedURIComponent",
                return_value='{"unexpected": []}',
            ):
                self.assertIsNone(process_file_sync(hashlist))
            with patch(
                "comet.services.dmm_ingester.decompressFromEncodedURIComponent",
                return_value="[]",
            ):
                self.assertEqual(process_file_sync(hashlist), [])

    def test_hashlist_decode_isolates_malformed_items(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "mixed.html"
            path.write_text('hashlist#payload"')
            payload = """[
                null,
                {"filename": 42},
                {"filename": "Bad.Size.2026", "hash": "bbbb", "bytes": "1"},
                {
                    "filename": "Valid.Movie.2026.1080p.WEB-DL",
                    "hash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "bytes": 1
                }
            ]"""

            with patch(
                "comet.services.dmm_ingester.decompressFromEncodedURIComponent",
                return_value=payload,
            ):
                self.assertEqual(
                    process_file_sync(path),
                    [
                        {
                            "hash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                            "filename": "Valid.Movie.2026.1080p.WEB-DL",
                            "size": 1,
                            "parsed_title": "Valid Movie",
                            "parsed_year": 2026,
                        }
                    ],
                )

    def test_hashlist_decode_reads_stored_list_by_id(self):
        list_id = "88ef286f-8582-434e-8d3b-2a61a678cf82"
        torrents = '[{"filename": "Valid.Movie.2026", "hash": "aa", "bytes": 1}]'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "lists").mkdir()
            page = root / f"{list_id}.html"
            page.write_text(f'<iframe src="https://x/hashlist#id={list_id}"></iframe>')

            self.assertIsNone(process_file_sync(page))

            stored = root / "lists" / f"{list_id}.txt"
            for content in ("payload\n", '<iframe src="https://x/hashlist#payload">'):
                stored.write_text(content)
                with (
                    patch(
                        "comet.services.dmm_ingester.decompressFromEncodedURIComponent",
                        side_effect=lambda data: (
                            torrents if data == "payload" else None
                        ),
                    ),
                    patch("comet.services.dmm_ingester.RTN.parse"),
                ):
                    result = process_file_sync(page)
                self.assertEqual([entry["hash"] for entry in result], ["aa"])

    def test_extract_rejects_path_traversal_before_writing(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive = root / "dmm.zip"
            target = root / "target"
            with zipfile.ZipFile(archive, "w") as zip_file:
                zip_file.writestr("valid/data.html", "valid")
                zip_file.writestr("../escaped.html", "escaped")

            with self.assertRaisesRegex(ValueError, "Unsafe DMM archive member"):
                extract_zip_sync(archive, target)

            self.assertFalse(target.exists())
            self.assertFalse((root / "escaped.html").exists())

    def test_extract_rejects_symlink_members(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive = root / "dmm.zip"
            target = root / "target"
            link = zipfile.ZipInfo("link")
            link.create_system = 3
            link.external_attr = 0o120777 << 16
            with zipfile.ZipFile(archive, "w") as zip_file:
                zip_file.writestr(link, "../outside")

            with self.assertRaisesRegex(ValueError, "Unsafe DMM archive member"):
                extract_zip_sync(archive, target)

            self.assertFalse(target.exists())

    def test_extract_accepts_current_nested_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive = root / "dmm.zip"
            target = root / "target"
            with zipfile.ZipFile(archive, "w") as zip_file:
                zip_file.writestr("hashlists/data.html", "valid")

            extract_zip_sync(archive, target)

            self.assertEqual((target / "hashlists" / "data.html").read_text(), "valid")
