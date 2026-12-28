import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from databases import Database

from comet.core.schema_specs import TORRENTS_TABLE_SPEC
from comet.core.scrape import ScrapeContext
from comet.services.orchestration import TorrentManager, scraper_manager, settings
from comet.utils.parsing import load_cached_parsed


class TorrentOrchestrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_background_does_not_requeue_live_results(self):
        manager = TorrentManager(
            "movie",
            "tt123",
            "tt123",
            "Ghost Soldier",
            2026,
            None,
            None,
            None,
            {},
            False,
        )
        key = "a" * 40

        async def scrape(request):
            if request.context == ScrapeContext.LIVE:
                yield (
                    "Test",
                    [
                        {
                            "infoHash": key,
                            "title": "Ghost.Soldier.2026.1080p",
                            "size": 100,
                            "sources": [],
                            "seeders": 1,
                            "fileIndex": None,
                            "tracker": "Test",
                        }
                    ],
                    0.1,
                    "success",
                    {"Test"},
                )
            else:
                self.assertIn("Test", request.skip_scrapers)

        with (
            patch.object(scraper_manager, "scrape_all", new=scrape),
            patch(
                "comet.services.orchestration.torrent_update_queue.add_torrent_infos"
            ) as enqueue,
        ):
            await manager.scrape_torrents(ScrapeContext.LIVE)
            manager.torrents[key]["fileIndex"] = 4
            await manager.scrape_torrents(ScrapeContext.BACKGROUND)
        enqueue.assert_awaited_once()
        self.assertEqual(manager.torrents[key]["fileIndex"], 4)

    async def test_recover_cached_titles_once_without_refreshing_age(self):
        manager = TorrentManager(
            "movie",
            "tt38686316",
            "tt38686316",
            "Ghost Soldier",
            2026,
            None,
            None,
            None,
            {},
            False,
        )
        with tempfile.TemporaryDirectory() as tmp:
            db = Database(f"sqlite+aiosqlite:///{Path(tmp) / 'cache.db'}")
            async with db:
                await db.execute(
                    TORRENTS_TABLE_SPEC.create_sql.format(table_name="torrents")
                )
                await db.execute_many(
                    """
                    INSERT INTO torrents (media_id, info_hash, title, parsed_json, updated_at)
                    VALUES ('tt38686316', :hash, :title, :parsed, 100)
                    """,
                    [
                        {
                            "hash": "a" * 40,
                            "title": "Ghost.Soldier.2026.1080p.WEB-DL",
                            "parsed": "{}",
                        },
                        {
                            "hash": "b" * 40,
                            "title": "Ghost.Soldier.2026.720p",
                            "parsed": '{"raw_title":"old","unknown":true}',
                        },
                        {
                            "hash": "c" * 40,
                            "title": "Another.Movie.2026",
                            "parsed": "bad",
                        },
                        {
                            "hash": "d" * 40,
                            "title": "Ghost.Soldier.1995",
                            "parsed": "{}",
                        },
                    ],
                )
                with patch("comet.services.orchestration.database", db):
                    await manager.get_cached_torrents()
                    self.assertEqual(set(manager.torrents), {"a" * 40, "b" * 40})
                    self.assertEqual(
                        manager.torrents["a" * 40]["parsed"].resolution, "1080p"
                    )
                    self.assertEqual(manager.ready_to_cache, [])
                    rows = await db.fetch_all(
                        "SELECT * FROM torrents ORDER BY info_hash"
                    )
                    self.assertTrue(all(row["updated_at"] == 100 for row in rows))
                    self.assertTrue(
                        all(load_cached_parsed(row["parsed_json"]) for row in rows[:2])
                    )
                    self.assertEqual(
                        [row["parsed_json"] for row in rows[2:]], ["bad", "{}"]
                    )
                    manager.torrents.clear()
                    with patch.object(db, "execute_many") as write:
                        await manager.get_cached_torrents()
                    write.assert_not_called()
                    self.assertEqual(len(manager.torrents), 2)

    async def test_cache_recovery_respects_episode_even_if_write_fails(self):
        manager = TorrentManager(
            "series",
            "tt123:1:1",
            "tt123",
            "Show",
            2024,
            None,
            1,
            1,
            {},
            False,
        )
        rows = [
            {
                "media_id": "tt123",
                "info_hash": str(n) * 40,
                "season_norm": 1,
                "episode_norm": -1,
                "episode": None,
                "file_index": 0,
                "title": f"Show.S01E0{n}.mkv",
                "parsed_json": "{}",
                "sources_json": "[]",
                "size": 10,
                "seeders": 2,
                "tracker": "cache",
                "updated_at": 1,
            }
            for n in (1, 2)
        ]
        with (
            patch.object(manager, "_fetch_cached_rows", return_value=rows),
            patch(
                "comet.services.orchestration.database.execute_many",
                side_effect=RuntimeError("write failed"),
            ),
        ):
            await manager.get_cached_torrents()
        self.assertEqual(set(manager.torrents), {"1" * 40})

    async def test_scrapers_receive_titles_selected_from_configured_languages(self):
        manager = TorrentManager(
            media_type="movie",
            media_full_id="tt123",
            media_only_id="tt123",
            title="The Life Ahead",
            year=2020,
            year_end=None,
            season=None,
            episode=None,
            aliases={
                "lang:it": ["La vita davanti a sé"],
                "lang:fr": ["La Vie devant soi"],
            },
            remove_adult_content=False,
        )
        captured = []

        async def capture_request(request):
            captured.append(request)
            if False:
                yield None

        with (
            patch.object(settings, "INDEXER_LANGUAGES", ["it"]),
            patch.object(settings, "INDEXER_INCLUDE_CANONICAL_TITLE", False),
            patch.object(settings, "INDEXER_INCLUDE_ORIGINAL_TITLE", True),
            patch.object(scraper_manager, "scrape_all", new=capture_request),
            patch.object(manager, "cache_torrents"),
            patch("comet.services.orchestration.logger.log") as log,
        ):
            await manager.scrape_torrents(ScrapeContext.LIVE)

        self.assertEqual(
            captured[0].query_titles,
            ("La vita davanti a se",),
        )
        self.assertIs(captured[0].context, ScrapeContext.LIVE)
        log.assert_any_call(
            "SCRAPER",
            "🔤 Indexer titles (1): “La vita davanti a se”",
        )

    async def test_filter_manager_logs_scraper_response_time(self):
        manager = TorrentManager(
            media_type="movie",
            media_full_id="tt123",
            media_only_id="tt123",
            title="Movie",
            year=2026,
            year_end=None,
            season=None,
            episode=None,
            aliases={},
            remove_adult_content=False,
        )

        with patch("comet.services.orchestration.logger.log") as log:
            await manager.filter_manager("Example", [], response_time=0.875)

        log.assert_called_once_with(
            "SCRAPER", "Scraper Example found 0 torrents. Took 0.88s."
        )

    async def test_filter_manager_isolates_invalid_scraper_results(self):
        manager = TorrentManager(
            media_type="movie",
            media_full_id="tt123",
            media_only_id="tt123",
            title="Movie",
            year=2026,
            year_end=None,
            season=None,
            episode=None,
            aliases={},
            remove_adult_content=False,
        )
        valid = {
            "title": "Movie.2026.1080p.WEB-DL",
            "infoHash": "a" * 40,
            "fileIndex": None,
            "seeders": 1,
            "size": 1000,
            "tracker": "Test",
            "sources": [],
        }

        def passthrough(torrents, *args):
            del args
            return torrents

        with (
            patch("comet.services.orchestration.get_executor", return_value=None),
            patch(
                "comet.services.orchestration.filter_worker",
                side_effect=passthrough,
            ),
        ):
            await manager.filter_manager(
                "ThirdParty",
                [
                    None,
                    {"title": "Broken"},
                    {
                        "title": "Missing.fields",
                        "infoHash": "b" * 40,
                        "tracker": "Test",
                        "sources": [],
                    },
                    valid,
                ],
            )
            await manager.filter_manager("ThirdParty", None)

        self.assertEqual(manager.ready_to_cache, [valid])

    async def test_scrape_waits_until_cache_updates_are_enqueued(self):
        manager = TorrentManager(
            media_type="movie",
            media_full_id="tt123",
            media_only_id="tt123",
            title="Title",
            year=2024,
            year_end=None,
            season=None,
            episode=None,
            aliases={},
            remove_adult_content=False,
        )
        cache_started = asyncio.Event()
        release_cache = asyncio.Event()

        async def no_scraper_results(request):
            del request
            if False:
                yield None

        async def cache_torrents():
            cache_started.set()
            await release_cache.wait()

        with (
            patch.object(scraper_manager, "scrape_all", new=no_scraper_results),
            patch.object(manager, "cache_torrents", new=cache_torrents),
        ):
            scrape = asyncio.create_task(manager.scrape_torrents(ScrapeContext.LIVE))
            await cache_started.wait()
            await asyncio.sleep(0)
            self.assertFalse(scrape.done())
            release_cache.set()
            await scrape

    async def test_cache_media_id_reads_start_concurrently(self):
        manager = TorrentManager(
            media_type="movie",
            media_full_id="tt123",
            media_only_id="tt123",
            title="Title",
            year=2024,
            year_end=None,
            season=None,
            episode=None,
            aliases={},
            remove_adult_content=False,
        )
        manager.cache_media_ids = ["tt123", "kitsu:456"]
        primary_started = asyncio.Event()
        alternate_started = asyncio.Event()

        async def fetch_rows(media_id):
            if media_id == "tt123":
                primary_started.set()
                await alternate_started.wait()
            else:
                alternate_started.set()
                await primary_started.wait()
            return []

        with patch.object(manager, "_fetch_cached_rows", new=fetch_rows):
            await asyncio.wait_for(manager.get_cached_torrents(), timeout=1)

        self.assertTrue(primary_started.is_set())
        self.assertTrue(alternate_started.is_set())

    async def test_corrupt_cached_parse_does_not_discard_valid_peer(self):
        manager = TorrentManager(
            media_type="movie",
            media_full_id="tt123",
            media_only_id="tt123",
            title="Title",
            year=2024,
            year_end=None,
            season=None,
            episode=None,
            aliases={},
            remove_adult_content=False,
        )
        base_row = {
            "file_index": 0,
            "seeders": 1,
            "size": 100,
            "tracker": "cache",
            "sources_json": '["tracker:first", null]',
            "episode": None,
            "updated_at": 1,
        }
        rows = [
            {
                **base_row,
                "info_hash": "a" * 40,
                "title": "Corrupt.mkv",
                "parsed_json": "not-json",
            },
            {
                **base_row,
                "info_hash": "b" * 40,
                "title": "Valid.mkv",
                "parsed_json": '{"raw_title":"Valid.mkv"}',
            },
        ]

        with patch.object(manager, "_fetch_cached_rows", return_value=rows):
            await manager.get_cached_torrents()

        self.assertNotIn("a" * 40, manager.torrents)
        self.assertEqual(manager.torrents["b" * 40]["sources"], ["tracker:first"])

        manager.torrents.clear()
        with (
            patch.object(manager, "_fetch_cached_rows", return_value=rows),
            patch.object(manager, "_filter_torrents", side_effect=RuntimeError),
        ):
            await manager.get_cached_torrents()
        self.assertEqual(set(manager.torrents), {"b" * 40})

    async def test_series_cache_projects_episode_children_without_losing_pack_title(
        self,
    ):
        manager = TorrentManager(
            media_type="series",
            media_full_id="tt123",
            media_only_id="tt123",
            title="Show",
            year=2024,
            year_end=None,
            season=None,
            episode=None,
            aliases={},
            remove_adult_content=False,
        )
        pack_hash = "a" * 40
        episode_hash = "b" * 40
        base_row = {
            "seeders": 1,
            "size": 100,
            "tracker": "cache",
            "sources_json": "[]",
            "updated_at": 1,
        }
        rows = [
            {
                **base_row,
                "info_hash": pack_hash,
                "file_index": None,
                "title": "Show.S01.COMPLETE.mkv",
                "episode": None,
                "parsed_json": (
                    '{"raw_title":"Show.S01.COMPLETE.mkv","seasons":[1],"episodes":[]}'
                ),
            },
            {
                **base_row,
                "info_hash": pack_hash,
                "file_index": 1,
                "title": "Show.S01E01.mkv",
                "episode": 1,
                "parsed_json": (
                    '{"raw_title":"Show.S01E01.mkv","seasons":[1],"episodes":[1]}'
                ),
            },
            {
                **base_row,
                "info_hash": episode_hash,
                "file_index": 0,
                "title": "Show.S02E03.mkv",
                "episode": 3,
                "parsed_json": (
                    '{"raw_title":"Show.S02E03.mkv","seasons":[2],"episodes":[3]}'
                ),
            },
        ]

        with patch.object(manager, "_fetch_cached_rows", return_value=rows):
            await manager.get_cached_torrents()

        self.assertEqual(set(manager.torrents), {pack_hash, episode_hash})
        self.assertEqual(
            manager.torrents[pack_hash]["title"],
            "Show.S01.COMPLETE.mkv",
        )
        self.assertEqual(
            manager.torrents[episode_hash]["title"],
            "Show.S02E03.mkv",
        )

    async def test_background_scrape_skips_sources_that_succeeded_live(self):
        manager = TorrentManager(
            media_type="movie",
            media_full_id="tt123",
            media_only_id="tt123",
            title="Movie",
            year=2026,
            year_end=None,
            season=None,
            episode=None,
            aliases={},
            remove_adult_content=False,
        )
        requests = []

        async def fake_scrape_all(request):
            requests.append(request)
            if request.context == ScrapeContext.LIVE:
                yield "Stremthru #1", [], 0.1, "success", frozenset({"Stremthru #1"})
                yield "Jackett #1", [], 0.1, "success", frozenset({"Jackett #1:fast"})
                yield "Stremthru #2", [], 0.1, "timeout", frozenset()
            else:
                yield "Stremthru #2", [], 0.1, "success", frozenset({"Stremthru #2"})

        with (
            patch.object(scraper_manager, "scrape_all", new=fake_scrape_all),
            patch.object(manager, "filter_manager", new=AsyncMock()),
            patch.object(manager, "cache_torrents", new=AsyncMock()),
        ):
            await manager.scrape_torrents(ScrapeContext.LIVE)
            await manager.scrape_torrents(ScrapeContext.BACKGROUND)

        self.assertEqual(requests[0].skip_scrapers, frozenset())
        self.assertEqual(
            requests[1].skip_scrapers,
            frozenset({"Stremthru #1", "Jackett #1:fast"}),
        )
