import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from comet.core.scrape import ScrapeContext
from comet.scrapers.helpers.indexer import resolve_indexer_release
from comet.scrapers.jackett import JackettScraper
from comet.scrapers.models import ScrapeRequest
from comet.scrapers.prowlarr import ProwlarrScraper
from comet.scrapers.stremthru import StremthruScraper

REQUEST = ScrapeRequest(
    media_type="movie",
    media_id="tt123",
    media_only_id="tt123",
    title="Movie",
)


def _torrent(info_hash):
    return {
        "title": info_hash,
        "infoHash": info_hash,
        "fileIndex": None,
        "seeders": None,
        "size": None,
        "tracker": "indexer",
        "sources": [],
    }


def _jackett_result(token):
    return {
        "Details": token,
        "InfoHash": token.ljust(40, "0"),
        "Title": token,
        "Seeders": 1,
        "Size": 1,
        "Tracker": "indexer",
        "Link": None,
    }


class _StremthruResponse:
    status = 200

    def __init__(self, body):
        self.body = body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        return None

    async def text(self):
        return self.body


class _StremthruSession:
    def __init__(self, body):
        self.body = body

    def get(self, _):
        return _StremthruResponse(self.body)


class IndexerScraperTests(unittest.IsolatedAsyncioTestCase):
    async def test_indexers_search_every_localized_episode_title(self):
        request = ScrapeRequest(
            media_type="series",
            media_id="tt123:1:2",
            media_only_id="tt123",
            title="English",
            season=1,
            episode=2,
            search_titles=("English", "Italiano"),
        )
        expected_queries = {
            "English",
            "English S01",
            "English S01E02",
            "Italiano",
            "Italiano S01",
            "Italiano S01E02",
        }

        jackett = JackettScraper(None, None, "https://jackett.test")
        jackett.fetch_jackett_results = AsyncMock(return_value=[])
        with patch("comet.scrapers.jackett.settings.JACKETT_INDEXERS", ["indexer"]):
            await jackett.scrape(request)
        self.assertEqual(
            {call.args[1] for call in jackett.fetch_jackett_results.await_args_list},
            expected_queries,
        )

        prowlarr = ProwlarrScraper(None, None, "https://prowlarr.test")
        prowlarr._fetch_search_results = AsyncMock(return_value=[])
        with patch("comet.scrapers.prowlarr.settings.PROWLARR_INDEXERS", ["1"]):
            await prowlarr.scrape(request)
        self.assertEqual(
            {call.args[0] for call in prowlarr._fetch_search_results.await_args_list},
            expected_queries,
        )

    async def test_jackett_isolates_malformed_and_failed_results(self):
        results = [
            {"Details": "first", "token": "first"},
            None,
            {"token": "missing-details"},
            {"Details": "failed", "token": "failed"},
            {"Details": "second", "token": "second"},
        ]

        async def process(result, media_id, season):
            del media_id, season
            if result["token"] == "failed":
                raise RuntimeError("bad torrent payload")
            return [None, _torrent(result["token"])]

        scraper = JackettScraper(None, None, "https://jackett.test")
        scraper.fetch_jackett_results = AsyncMock(return_value=results)
        scraper.process_torrent = AsyncMock(side_effect=process)
        with patch("comet.scrapers.jackett.settings.JACKETT_INDEXERS", ["indexer"]):
            torrents = await scraper.scrape(REQUEST)

        self.assertEqual(
            [torrent["infoHash"] for torrent in torrents], ["first", "second"]
        )

    async def test_prowlarr_isolates_malformed_search_results(self):
        results = [
            {"infoUrl": "first", "token": "first"},
            None,
            {"token": "missing-info-url"},
            {"infoUrl": "second", "token": "second"},
        ]

        async def process(result, media_id, season):
            del media_id, season
            return [None, _torrent(result["token"])]

        scraper = ProwlarrScraper(None, None, "https://prowlarr.test")
        scraper._fetch_search_results = AsyncMock(return_value=results)
        scraper.process_torrent = AsyncMock(side_effect=process)
        with patch("comet.scrapers.prowlarr.settings.PROWLARR_INDEXERS", ["1"]):
            torrents = await scraper.scrape(REQUEST)

        self.assertEqual(
            [torrent["infoHash"] for torrent in torrents], ["first", "second"]
        )

    async def test_prowlarr_logs_failed_query_and_preserves_other_results(self):
        request = REQUEST.model_copy(update={"search_titles": ("Working", "Failed")})

        async def search(query):
            if query == "Failed":
                raise RuntimeError("transport failed")
            return [{"infoUrl": "working"}]

        scraper = ProwlarrScraper(None, None, "https://prowlarr.test")
        scraper._fetch_search_results = AsyncMock(side_effect=search)
        scraper.process_torrent = AsyncMock(return_value=[_torrent("working")])
        with (
            patch("comet.scrapers.prowlarr.settings.PROWLARR_INDEXERS", ["1"]),
            patch("comet.scrapers.base.logger.opt") as logger_opt,
        ):
            torrents = await scraper.scrape(request)

        self.assertEqual(
            [torrent["infoHash"] for torrent in torrents],
            ["working"],
        )
        logger_opt.assert_called_once_with(depth=1)
        logger_opt.return_value.warning.assert_called_once_with(
            "Prowlarr query 'Failed' (https://prowlarr.test) failed: "
            "RuntimeError: transport failed"
        )

    async def test_jackett_consolidates_download_failures_per_indexer(self):
        results = [
            {
                "Details": "alpha-1",
                "Title": "alpha-1",
                "Seeders": None,
                "Size": 1,
                "Tracker": "alpha",
                "Link": "http://jackett/dl/alpha/1",
            },
            {
                "Details": "alpha-2",
                "Title": "alpha-2",
                "Seeders": None,
                "Size": 1,
                "Tracker": "alpha",
                "Link": "http://jackett/dl/alpha/2",
            },
            {
                "Details": "beta-1",
                "Title": "beta-1",
                "Seeders": None,
                "Size": 1,
                "Tracker": "beta",
                "Link": "http://jackett/dl/beta/1",
            },
        ]

        scraper = JackettScraper(None, None, "https://jackett.test")
        scraper.fetch_jackett_results = AsyncMock(return_value=results)
        with (
            patch("comet.scrapers.jackett.settings.JACKETT_INDEXERS", ["indexer"]),
            patch(
                "comet.scrapers.helpers.indexer.download_torrent",
                AsyncMock(return_value=(None, None, None)),
            ),
            patch("comet.scrapers.base.logger.debug") as debug,
        ):
            torrents = await scraper.scrape(REQUEST)

        self.assertEqual(torrents, [])
        self.assertEqual(
            [call.args[0] for call in debug.call_args_list],
            [
                "Failed to download 2 torrent(s) from alpha "
                "(in most cases, you can ignore this error)",
                "Failed to download 1 torrent(s) from beta "
                "(in most cases, you can ignore this error)",
            ],
        )

    async def test_prowlarr_consolidates_download_failures_per_indexer(self):
        results = [
            {
                "infoUrl": "alpha-1",
                "title": "alpha-1",
                "seeders": None,
                "size": 1,
                "indexer": "alpha",
                "downloadUrl": "http://prowlarr/dl/alpha/1",
            },
            {
                "infoUrl": "beta-1",
                "title": "beta-1",
                "seeders": None,
                "size": 1,
                "indexer": "beta",
                "downloadUrl": "http://prowlarr/dl/beta/1",
            },
        ]

        scraper = ProwlarrScraper(None, None, "https://prowlarr.test")
        scraper._fetch_search_results = AsyncMock(return_value=results)
        with (
            patch("comet.scrapers.prowlarr.settings.PROWLARR_INDEXERS", ["1"]),
            patch(
                "comet.scrapers.helpers.indexer.download_torrent",
                AsyncMock(return_value=(None, None, None)),
            ),
            patch("comet.scrapers.base.logger.debug") as debug,
        ):
            torrents = await scraper.scrape(REQUEST)

        self.assertEqual(torrents, [])
        self.assertEqual(
            [call.args[0] for call in debug.call_args_list],
            [
                "Failed to download 1 torrent(s) from alpha "
                "(in most cases, you can ignore this error)",
                "Failed to download 1 torrent(s) from beta "
                "(in most cases, you can ignore this error)",
            ],
        )

    async def test_indexer_release_skips_download_when_hash_is_known(self):
        download = AsyncMock()
        add_torrent = AsyncMock()
        with (
            patch("comet.scrapers.helpers.indexer.download_torrent", download),
            patch(
                "comet.scrapers.helpers.indexer.add_torrent_queue.add_torrent",
                add_torrent,
            ),
        ):
            torrents = await resolve_indexer_release(
                None,
                title="Show S01",
                seeders="7",
                size=10,
                tracker="indexer",
                info_hash="ABC",
                magnet_url="magnet:?xt=urn:btih:ABC&tr=udp%3A%2F%2Ft",
                download_url="https://prowlarr.test/1/download",
                grab_known_hash=False,
                media_id="tt123",
                season=1,
            )

        download.assert_not_awaited()
        add_torrent.assert_awaited_once()
        self.assertEqual(
            torrents,
            [
                {
                    "title": "Show S01",
                    "infoHash": "abc",
                    "fileIndex": None,
                    "seeders": 7,
                    "size": 10,
                    "tracker": "indexer",
                    "sources": ["udp://t"],
                }
            ],
        )

    async def test_indexer_release_grabs_known_hash_and_falls_back(self):
        with patch(
            "comet.scrapers.helpers.indexer.download_torrent",
            AsyncMock(return_value=(None, None, None)),
        ) as download:
            torrents = await resolve_indexer_release(
                None,
                title="Movie",
                seeders=1,
                size=1,
                tracker="indexer",
                info_hash="ABC",
                magnet_url=None,
                download_url="https://jackett.test/dl/1",
                grab_known_hash=True,
                media_id="tt123",
                season=None,
            )

        download.assert_awaited_once()
        self.assertEqual([t["infoHash"] for t in torrents], ["abc"])

    async def test_indexer_release_downloads_when_hash_is_unknown(self):
        metadata = {
            "info_hash": "DEF",
            "sources": ["udp://t"],
            "files": [
                {"index": 0, "title": "Show S01E01.mkv", "size": 1},
                {"index": 1, "title": "Show S01E02.mkv", "size": 2},
            ],
        }
        with (
            patch(
                "comet.scrapers.helpers.indexer.download_torrent",
                AsyncMock(return_value=(b"torrent", None, None)),
            ) as download,
            patch(
                "comet.scrapers.helpers.indexer.extract_torrent_metadata",
                return_value=metadata,
            ),
        ):
            torrents = await resolve_indexer_release(
                "session",
                title="Show S01",
                seeders=None,
                size=3,
                tracker="indexer",
                info_hash=None,
                magnet_url=None,
                download_url="https://prowlarr.test/1/download",
                grab_known_hash=False,
                media_id="tt123",
                season=1,
            )

        download.assert_awaited_once_with("session", "https://prowlarr.test/1/download")
        self.assertEqual(
            [(t["infoHash"], t["fileIndex"], t["size"]) for t in torrents],
            [("def", 0, 1), ("def", 1, 2)],
        )

    async def test_indexer_release_without_hash_or_metadata_is_dropped(self):
        with patch(
            "comet.scrapers.helpers.indexer.download_torrent",
            AsyncMock(return_value=(None, None, None)),
        ):
            torrents = await resolve_indexer_release(
                None,
                title="Private",
                seeders=1,
                size=1,
                tracker="indexer",
                info_hash=None,
                magnet_url=None,
                download_url="https://prowlarr.test/1/download",
                grab_known_hash=False,
                media_id="tt123",
                season=None,
            )

        self.assertEqual(torrents, [])

    async def test_stremthru_preserves_optional_size_and_seeders(self):
        xml = f"""
        <rss xmlns:torznab="http://torznab.com/schemas/2015/feed">
          <channel>
            <item>
              <title>Movie.1080p</title>
              <torznab:attr name="infohash" value="{'a' * 40}" />
              <torznab:attr name="seeders" value="35" />
            </item>
            <item>
              <title>Movie.720p</title>
              <torznab:attr name="infohash" value="{'b' * 40}" />
              <torznab:attr name="size" value="1000" />
              <torznab:attr name="seeders" value="0" />
            </item>
            <item>
              <title>Movie.480p</title>
              <torznab:attr name="infohash" value="{'c' * 40}" />
              <torznab:attr name="size" value="-1" />
              <torznab:attr name="seeders" value="unknown" />
            </item>
            <item><title>Missing hash</title></item>
          </channel>
        </rss>
        """
        scraper = StremthruScraper(None, _StremthruSession(xml), "https://test")
        torrents = await scraper.scrape(REQUEST)
        self.assertEqual(
            [(t["size"], t["seeders"]) for t in torrents],
            [(None, 35), (1000, 0), (None, None)],
        )

    async def test_stremthru_discards_invalid_magnets_before_filtering(self):
        xml = """
        <rss xmlns:torznab="http://torznab.com/schemas/2015/feed">
          <channel>
            <item>
              <title>Invalid Magnet</title>
              <torznab:attr name="size" value="1000" />
              <torznab:attr name="infohash" value="1111111111111111111111111111111111111111" />
            </item>
            <item>
              <title>Obsession.2026.1080p.WEB-DL.x264</title>
              <torznab:attr name="size" value="2000" />
              <torznab:attr name="infohash" value="2222222222222222222222222222222222222222" />
              <torznab:attr name="indexername" value="Knaben" />
            </item>
            <item>
              <title>Obsession.2026.720p.WEB-DL.x264</title>
              <torznab:attr name="size" value="1000" />
              <torznab:attr name="infohash" value="3333333333333333333333333333333333333333" />
            </item>
          </channel>
        </rss>
        """
        scraper = StremthruScraper(None, _StremthruSession(xml), "https://test")

        torrents = await scraper.scrape(REQUEST)

        self.assertEqual(
            [(torrent["infoHash"], torrent["tracker"]) for torrent in torrents],
            [("2" * 40, "StremThru|Knaben"), ("3" * 40, "StremThru")],
        )

    async def test_jackett_live_budget_moves_unfinished_indexers_to_background(self):
        blocked = asyncio.Event()
        indexers = ["fast", "slow-search", "slow-process"]

        def build_scraper(fetch, process):
            scraper = JackettScraper(None, None, "https://jackett.test")
            scraper.name = "Jackett #1"
            scraper.fetch_jackett_results = fetch
            scraper.process_torrent = process
            return scraper

        async def live_fetch(indexer, query):
            del query
            if indexer == "slow-search":
                await blocked.wait()
            return [_jackett_result(indexer)]

        async def live_process(result, media_id, season):
            del media_id, season
            if result["Title"] == "slow-process":
                await blocked.wait()
            return [_torrent(result["InfoHash"])]

        live_scraper = build_scraper(live_fetch, live_process)
        with (
            patch("comet.scrapers.jackett.settings.JACKETT_INDEXERS", indexers),
            patch("comet.scrapers.jackett.settings.INDEXER_LIVE_TIMEOUT", 0.05),
        ):
            live_torrents = await live_scraper.scrape(REQUEST)

        self.assertEqual(
            [torrent["infoHash"] for torrent in live_torrents],
            [_jackett_result("fast")["InfoHash"]],
        )
        self.assertEqual(live_scraper.completed_entries, {"Jackett #1:fast"})

        queried = []

        async def background_fetch(indexer, query):
            del query
            queried.append(indexer)
            return [_jackett_result(indexer)]

        async def background_process(result, media_id, season):
            del media_id, season
            return [_torrent(result["InfoHash"])]

        background_scraper = build_scraper(background_fetch, background_process)
        request = ScrapeRequest(
            media_type="movie",
            media_id="tt123",
            media_only_id="tt123",
            title="Movie",
            context=ScrapeContext.BACKGROUND,
            skip_scrapers=frozenset({"Jackett #1:fast"}),
        )
        with patch("comet.scrapers.jackett.settings.JACKETT_INDEXERS", indexers):
            background_torrents = await background_scraper.scrape(request)

        self.assertEqual(sorted(queried), ["slow-process", "slow-search"])
        self.assertEqual(
            sorted(torrent["infoHash"] for torrent in background_torrents),
            sorted(_jackett_result(indexer)["InfoHash"] for indexer in queried),
        )

    async def test_jackett_marks_instance_when_all_indexers_finish_live(self):
        indexers = ["alpha", "beta"]

        async def fetch(indexer, query):
            del query
            return [_jackett_result(indexer)]

        async def process(result, media_id, season):
            del media_id, season
            return [_torrent(result["InfoHash"])]

        scraper = JackettScraper(None, None, "https://jackett.test")
        scraper.name = "Jackett #1"
        scraper.fetch_jackett_results = fetch
        scraper.process_torrent = process
        with (
            patch("comet.scrapers.jackett.settings.JACKETT_INDEXERS", indexers),
            patch("comet.scrapers.jackett.settings.INDEXER_LIVE_TIMEOUT", 1.0),
        ):
            await scraper.scrape(REQUEST)

        self.assertEqual(
            scraper.completed_entries,
            {"Jackett #1", "Jackett #1:alpha", "Jackett #1:beta"},
        )
