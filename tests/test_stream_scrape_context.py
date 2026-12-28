import unittest
from unittest.mock import AsyncMock, patch

from comet.core.scrape import ScrapeContext
from comet.services.media_search import background_scrape


class StreamScrapeContextTests(unittest.IsolatedAsyncioTestCase):
    async def test_background_only_checks_new_hashes_once(self):
        manager = AsyncMock()
        manager.torrents = {"existing": {}}
        lock = AsyncMock()
        lock.acquire.return_value = True

        async def run(operation):
            return await operation

        async def scrape(context):
            self.assertIs(context, ScrapeContext.BACKGROUND)
            manager.torrents.update(
                {"existing": {"updated": True}, "new": {"size": 123}}
            )

        manager.scrape_torrents.side_effect = scrape
        lock.run.side_effect = run
        with (
            patch("comet.services.media_search.DistributedLock", return_value=lock),
            patch("comet.services.media_search.mark_scope_scraped"),
            patch(
                "comet.services.media_search.get_and_cache_multi_service_availability"
            ) as check,
        ):
            for _ in range(2):
                await background_scrape(
                    manager, "tt123", [{"service": "torbox"}], "", None
                )
        check.assert_awaited_once()
        self.assertEqual(check.await_args.args[2], {"new": {"size": 123}})
        self.assertEqual(manager.scrape_torrents.await_count, 2)

    async def test_empty_cache_refresh_does_not_mark_scope_scraped(self):
        manager = AsyncMock()
        manager.torrents = {}
        lock = AsyncMock()
        lock.acquire.return_value = True

        async def run(operation):
            return await operation

        lock.run.side_effect = run

        with (
            patch(
                "comet.services.media_search.DistributedLock",
                return_value=lock,
            ),
            patch(
                "comet.services.media_search.mark_scope_scraped",
                new=AsyncMock(),
            ) as mark_scraped,
        ):
            await background_scrape(
                manager,
                media_id="tt123",
                debrid_entries=[],
                ip="127.0.0.1",
                session=None,
            )

        manager.scrape_torrents.assert_awaited_once_with(ScrapeContext.BACKGROUND)
        mark_scraped.assert_not_awaited()
        lock.release.assert_awaited_once()

    async def test_populated_cache_refresh_marks_scope_scraped(self):
        manager = AsyncMock()
        manager.torrents = {"a" * 40: {}}
        lock = AsyncMock()
        lock.acquire.return_value = True

        async def run(operation):
            return await operation

        lock.run.side_effect = run

        with (
            patch(
                "comet.services.media_search.DistributedLock",
                return_value=lock,
            ),
            patch(
                "comet.services.media_search.mark_scope_scraped",
                new=AsyncMock(),
            ) as mark_scraped,
        ):
            await background_scrape(
                manager,
                media_id="tt123",
                debrid_entries=[],
                ip="127.0.0.1",
                session=None,
            )

        manager.scrape_torrents.assert_awaited_once_with(ScrapeContext.BACKGROUND)
        mark_scraped.assert_awaited_once_with("tt123")
        lock.release.assert_awaited_once()
