import unittest
from unittest.mock import AsyncMock, patch

from comet.scrapers.aiostreams import AiostreamsScraper
from comet.scrapers.cauldron import CauldronScraper
from comet.scrapers.comet import CometScraper
from comet.scrapers.debridio import DebridioScraper
from comet.scrapers.ilcorsaroviola import IlCorsaroViolaScraper
from comet.scrapers.jackettio import JackettioScraper
from comet.scrapers.mediafusion import MediaFusionScraper
from comet.scrapers.meteor import MeteorScraper
from comet.scrapers.models import ScrapeRequest
from comet.scrapers.peerflix import PeerflixScraper
from comet.scrapers.seadex import SeaDexScraper
from comet.scrapers.torbox import TorboxScraper
from comet.scrapers.torrentsdb import TorrentsDBScraper


class _Response:
    def __init__(self, payload, status=200, text=None):
        self.payload = payload
        self.status = status
        self._text = text

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        pass

    async def json(self):
        if isinstance(self.payload, Exception):
            raise self.payload
        return self.payload

    async def text(self):
        if self._text is not None:
            return self._text
        return str(self.payload)


class _Session:
    def __init__(self, payload, status=200, text=None):
        self.payload = payload
        self.status = status
        self.text = text

    def get(self, url, **kwargs):
        return _Response(self.payload, self.status, self.text)


REQUEST = ScrapeRequest(
    media_type="movie",
    media_id="tt123",
    media_only_id="tt123",
    title="Movie",
)


class StreamAddonScraperTests(unittest.IsolatedAsyncioTestCase):
    async def test_mediafusion_isolates_malformed_stream(self):
        payload = {
            "streams": [
                {
                    "description": "📂 First.Movie/\n👤 12\n🔗 RARBG",
                    "infoHash": "A" * 40,
                    "behaviorHints": {"videoSize": 1_000},
                    "sources": [],
                },
                {"infoHash": "B" * 40},
                {
                    "description": "📂 Second.Movie/\n👤 3\n🔗 YTS",
                    "infoHash": "C" * 40,
                    "behaviorHints": {"videoSize": 2_000},
                    "sources": ["tracker:second"],
                },
            ]
        }
        scraper = MediaFusionScraper(None, _Session(payload), "https://mf.test")

        torrents = await scraper.scrape(REQUEST)

        self.assertEqual(
            [torrent["title"] for torrent in torrents], ["First.Movie", "Second.Movie"]
        )
        self.assertEqual([torrent["seeders"] for torrent in torrents], [12, 3])

    async def test_aiostreams_isolates_malformed_stream(self):
        payload = {
            "data": {
                "results": [
                    {
                        "filename": "First.Movie",
                        "infoHash": "a" * 40,
                        "size": 1_000,
                        "sources": [],
                    },
                    {"infoHash": "b" * 40, "size": 10},
                    {
                        "filename": "Second.Movie",
                        "infoHash": "c" * 40,
                        "size": 2_000,
                        "indexer": "Usenet",
                        "sources": ["tracker:second"],
                    },
                ]
            }
        }
        scraper = AiostreamsScraper(None, _Session(payload), "https://aio.test")

        torrents = await scraper.scrape(REQUEST)

        self.assertEqual(
            [torrent["title"] for torrent in torrents], ["First.Movie", "Second.Movie"]
        )
        self.assertEqual(
            [torrent["tracker"] for torrent in torrents],
            ["AIOStreams", "AIOStreams|Usenet"],
        )

    async def test_cauldron_requests_p2p_and_parses_episode(self):
        session = _Session(
            {
                "streams": [
                    {"externalUrl": "https://cauldron.test/configure"},
                    {"title": "Bad", "infoHash": "invalid"},
                    {
                        "title": "Show.S01E01.mkv\nQuality: 720p\nSeeds: 0\nSize: 465 MB",
                        "infoHash": "A" * 40,
                        "fileIdx": 0,
                        "sources": ["tracker:first"],
                        "behaviorHints": {
                            "indexer": "Comet|The Pirate Bay",
                            "seeders": 0,
                        },
                    },
                ]
            }
        )
        request = REQUEST.model_copy(
            update={"media_type": "series", "media_id": "kitsu:7442:1"}
        )
        scraper = CauldronScraper(None, session, "https://cauldron.test")
        with patch.object(session, "get", wraps=session.get) as get:
            torrents = await scraper.scrape(request)
        get.assert_called_once_with(
            "https://cauldron.test/eyJwcm92aWRlcnMiOltdfQ/stream/series/kitsu:7442:1.json"
        )
        self.assertEqual(
            torrents,
            [
                {
                    "title": "Show.S01E01.mkv",
                    "infoHash": "a" * 40,
                    "fileIndex": 0,
                    "seeders": 0,
                    "size": 465 * 1024**2,
                    "tracker": "Cauldron|Comet|The Pirate Bay",
                    "sources": ["tracker:first"],
                }
            ],
        )

    async def test_cauldron_movie_prefers_exact_size_when_available(self):
        movie = {"title": "Movie.1080p\nSize: 1.5 GB", "infoHash": "b" * 40}
        session = _Session(
            {
                "streams": [
                    movie,
                    {
                        **movie,
                        "infoHash": "c" * 40,
                        "behaviorHints": {"videoSize": 1610612737},
                    },
                ]
            }
        )
        scraper = CauldronScraper(None, session, "https://cauldron.test")
        torrents = await scraper.scrape(REQUEST)
        self.assertEqual([t["size"] for t in torrents], [1610612736, 1610612737])
        self.assertIsNone(torrents[0]["fileIndex"])
        self.assertEqual(torrents[0]["tracker"], "Cauldron")

    async def test_meteor_uses_selected_anime_file(self):
        request = REQUEST.model_copy(
            update={"media_type": "series", "media_id": "kitsu:7442:1"}
        )
        session = _Session(
            {
                "streams": [
                    {"infoHash": "B" * 40, "behaviorHints": "invalid"},
                    {"url": "https://example.test/video"},
                    {
                        "infoHash": "A" * 40,
                        "fileIdx": 0,
                        "sources": ["tracker:first"],
                        "behaviorHints": {
                            "filename": "Show.S01E01.mkv",
                            "videoSize": 1234,
                            "folderSize": 9999,
                            "seeders": 0,
                        },
                    },
                ]
            }
        )
        scraper = MeteorScraper(None, session, "https://meteor.test")
        with patch.object(session, "get", wraps=session.get) as get:
            torrents = await scraper.scrape(request)
        get.assert_called_once_with(
            "https://meteor.test/stream/series/kitsu:7442:1.json"
        )
        self.assertEqual(
            torrents,
            [
                {
                    "title": "Show.S01E01.mkv",
                    "infoHash": "a" * 40,
                    "fileIndex": 0,
                    "size": 1234,
                    "seeders": 0,
                    "tracker": "Meteor",
                    "sources": ["tracker:first"],
                }
            ],
        )

    async def test_ilcorsaroviola_reads_provider_and_file_metadata(self):
        session = _Session(
            {
                "streams": [
                    None,
                    {"filename": "Bad", "infoHash": "A" * 40, "sources": [None]},
                    {
                        "title": "🎬 Movie.mkv\n🔗 💾 Torrentio (RARBG) 👥 12",
                        "filename": "Movie.mkv",
                        "infoHash": "B" * 40,
                        "size": 4321,
                        "_meta": {"seeders": 12},
                    },
                ]
            }
        )
        scraper = IlCorsaroViolaScraper(None, session, "https://icv.test")
        torrents = await scraper.scrape(REQUEST)
        self.assertEqual(
            torrents,
            [
                {
                    "title": "Movie.mkv",
                    "infoHash": "b" * 40,
                    "fileIndex": None,
                    "size": 4321,
                    "seeders": 12,
                    "tracker": "IlCorsaroViola|Torrentio (RARBG)",
                    "sources": [],
                }
            ],
        )

    async def test_stremio_scrapers_log_rate_limit_response(self):
        session = _Session(
            {
                "error": "Too Many Requests - Temporarily Blacklisted",
                "reason": "Torrent Stream flood",
                "retryAfterSeconds": 192,
            },
            status=429,
        )
        scraper = IlCorsaroViolaScraper(None, session, "https://icv.test")
        with patch("comet.scrapers.ilcorsaroviola.log_scraper_error") as log_error:
            torrents = await scraper.scrape(REQUEST)

        self.assertEqual(torrents, [])
        log_error.assert_called_once()
        error = log_error.call_args.args[3]
        self.assertIsInstance(error, RuntimeError)
        self.assertIn("429", str(error))
        self.assertIn("Torrent Stream flood", str(error))
        self.assertIn("retry after 192s", str(error))

    async def test_stremio_scrapers_log_non_json_error_body(self):
        session = _Session(
            ValueError("unexpected mimetype text/html"),
            status=403,
            text="<html><body>Blocked</body></html>",
        )
        scraper = MeteorScraper(None, session, "https://meteor.test")
        with patch("comet.scrapers.meteor.log_scraper_error") as log_error:
            torrents = await scraper.scrape(REQUEST)

        self.assertEqual(torrents, [])
        error = log_error.call_args.args[3]
        self.assertIn("403", str(error))
        self.assertIn("Blocked", str(error))

    async def test_torrentsdb_isolates_malformed_stream(self):
        payload = {
            "streams": [
                {
                    "title": "First.Movie\n👤 12 💾 1 GB ⚙️ RARBG",
                    "infoHash": "A" * 40,
                    "sources": [],
                },
                None,
                {"title": "Broken.Movie"},
                {
                    "title": "Second.Movie\n💾 2 GB",
                    "infoHash": "C" * 40,
                    "sources": ["tracker:second"],
                },
            ]
        }
        scraper = TorrentsDBScraper(None, _Session(payload))

        torrents = await scraper.scrape(REQUEST)

        self.assertEqual(
            [torrent["title"] for torrent in torrents], ["First.Movie", "Second.Movie"]
        )
        self.assertEqual([torrent["seeders"] for torrent in torrents], [12, None])

    async def test_peerflix_title_metadata_and_default_url(self):
        session = _Session(
            {
                "streams": [
                    {
                        "title": "Movie.4K\nMovie.mkv\n🇪🇸\n  👤 18 💾 1.5 GB 🌐 PelisPanda",
                        "infoHash": "A" * 40,
                        "fileIdx": 0,
                        "sources": ["tracker:first"],
                    },
                    {
                        "title": "Another.Movie\n🇪🇸\n  👤 0 🌐 Peerflix",
                        "infoHash": "B" * 40,
                        "fileIdx": None,
                        "sources": [],
                    },
                ]
            }
        )
        scraper = PeerflixScraper(None, session)
        with patch.object(session, "get", wraps=session.get) as get:
            torrents = await scraper.scrape(REQUEST)
        get.assert_called_once_with(
            "https://addon.peerflix.mov/stream/movie/tt123.json"
        )
        self.assertEqual(len(torrents), 2)
        self.assertEqual(
            torrents[0],
            {
                "title": "Movie.4K",
                "infoHash": "a" * 40,
                "fileIndex": 0,
                "seeders": 18,
                "size": 1610612736,
                "tracker": "Peerflix|PelisPanda",
                "sources": ["tracker:first"],
            },
        )
        self.assertIsNone(torrents[1]["fileIndex"])
        self.assertIsNone(torrents[1]["size"])
        self.assertEqual(torrents[1]["seeders"], 0)
        self.assertEqual(torrents[1]["tracker"], "Peerflix")

    async def test_peerflix_legacy_instance_preserves_exact_size(self):
        session = _Session(
            {
                "streams": [
                    {
                        "description": "Show.S01E01\n👤 4 💾 1 MB 🌐 RARBG",
                        "infoHash": "C" * 40,
                        "fileIdx": 2,
                        "sources": [],
                        "seed": 0,
                        "sizebytes": 1048577,
                    }
                ]
            }
        )
        scraper = PeerflixScraper(None, session, "https://legacy.test")
        with patch.object(session, "get", wraps=session.get) as get:
            torrents = await scraper.scrape(REQUEST)
        get.assert_called_once_with("https://legacy.test/stream/movie/tt123.json")
        self.assertEqual(torrents[0]["size"], 1048577)
        self.assertEqual(torrents[0]["seeders"], 0)
        self.assertEqual(torrents[0]["tracker"], "Peerflix|RARBG")

    async def test_peerflix_isolates_malformed_stream(self):
        payload = {
            "streams": [
                {
                    "description": "First.Movie\n🌐RARBG",
                    "infoHash": "A" * 40,
                    "fileIdx": 1,
                    "sources": [],
                },
                {"description": "Broken.Movie", "infoHash": "B" * 40},
                {
                    "description": "Second.Movie",
                    "infoHash": "C" * 40,
                    "fileIdx": 2,
                    "sources": ["tracker:second"],
                },
            ]
        }
        scraper = PeerflixScraper(None, _Session(payload))

        torrents = await scraper.scrape(REQUEST)

        self.assertEqual(
            [torrent["title"] for torrent in torrents], ["First.Movie", "Second.Movie"]
        )
        self.assertEqual([torrent["fileIndex"] for torrent in torrents], [1, 2])

    async def test_comet_isolates_malformed_stream(self):
        payload = {
            "streams": [
                {
                    "description": "📄 First.Movie\n👤 12 seeders\n🔎 RARBG",
                    "infoHash": "A" * 40,
                    "behaviorHints": {"videoSize": 1_000},
                    "sources": [],
                },
                {
                    "description": "📄 Broken.Movie\n👤 unknown seeders",
                    "infoHash": "B" * 40,
                    "behaviorHints": {},
                },
                {
                    "description": "📄 Second.Movie",
                    "infoHash": "C" * 40,
                    "behaviorHints": {"videoSize": 2_000},
                    "sources": ["tracker:second"],
                },
            ]
        }
        scraper = CometScraper(None, _Session(payload), "https://comet.test")

        torrents = await scraper.scrape(REQUEST)

        self.assertEqual(
            [torrent["title"] for torrent in torrents], ["First.Movie", "Second.Movie"]
        )
        self.assertEqual([torrent["seeders"] for torrent in torrents], [12, None])

    async def test_torbox_isolates_malformed_torrent(self):
        payload = {
            "data": {
                "torrents": [
                    {
                        "raw_title": "First.Movie",
                        "hash": "a" * 40,
                        "last_known_seeders": 12,
                        "size": 1_000,
                        "tracker": "RARBG",
                        "magnet": "magnet:?xt=urn:btih:first&tr=udp%3A%2F%2Ftracker.first",
                    },
                    {"raw_title": "Broken.Movie", "hash": "b" * 40},
                    {
                        "raw_title": "Second.Movie",
                        "hash": "c" * 40,
                        "last_known_seeders": 3,
                        "size": 2_000,
                        "tracker": "YTS",
                        "magnet": "magnet:?xt=urn:btih:second",
                    },
                ]
            }
        }
        scraper = TorboxScraper(None, _Session(payload))

        torrents = await scraper.scrape(REQUEST)

        self.assertEqual(
            [torrent["title"] for torrent in torrents], ["First.Movie", "Second.Movie"]
        )
        self.assertEqual(torrents[0]["sources"], ["udp://tracker.first"])

    async def test_jackettio_isolates_malformed_stream(self):
        payload = {
            "streams": [
                {
                    "title": "First.Movie\n💾 1 GB 👥 12 ⚙️ RARBG",
                    "infoHash": "a" * 40,
                },
                None,
                {"title": "Broken.Movie"},
                {"title": "Second.Movie", "infoHash": "c" * 40},
            ]
        }
        scraper = JackettioScraper(None, _Session(payload), "https://jackettio.test")

        torrents = await scraper.scrape(REQUEST)

        self.assertEqual(
            [torrent["title"] for torrent in torrents], ["First.Movie", "Second.Movie"]
        )
        self.assertEqual([torrent["seeders"] for torrent in torrents], [12, None])

    async def test_seadex_isolates_malformed_nested_records(self):
        payload = {
            "items": [
                None,
                {"expand": {"trs": [None, {"infoHash": "<redacted>"}]}},
                {
                    "expand": {
                        "trs": [
                            {
                                "infoHash": "a" * 40,
                                "files": [
                                    None,
                                    {"name": 42, "length": 10},
                                    {"name": "First.Movie", "length": 1_000},
                                ],
                            },
                            {
                                "infoHash": "c" * 40,
                                "files": [{"name": "Second.Movie", "length": 2_000}],
                            },
                        ]
                    }
                },
            ]
        }
        scraper = SeaDexScraper(None, _Session(payload))
        with (
            patch("comet.scrapers.seadex.anime_mapper.is_loaded", return_value=True),
            patch(
                "comet.scrapers.seadex.anime_mapper.get_anilist_id",
                new=AsyncMock(return_value=123),
            ),
        ):
            torrents = await scraper.scrape(REQUEST)

        self.assertEqual(
            [torrent["title"] for torrent in torrents], ["First.Movie", "Second.Movie"]
        )
        self.assertEqual([torrent["fileIndex"] for torrent in torrents], [2, 0])

    async def test_debridio_isolates_malformed_stream(self):
        payload = {
            "streams": [
                {
                    "title": "First.Movie\n💾 1 GB 👤 12 ⚙️ RARBG",
                    "url": f"https://debrid.test/{'a' * 40}/play",
                },
                {"title": "Broken.Movie", "url": None},
                {
                    "title": "Second.Movie",
                    "url": f"https://debrid.test/{'c' * 40}/play",
                },
            ]
        }
        scraper = DebridioScraper(None, _Session(payload))
        with (
            patch("comet.scrapers.debridio.settings.DEBRIDIO_API_KEY", "api"),
            patch("comet.scrapers.debridio.settings.DEBRIDIO_PROVIDER", "provider"),
            patch("comet.scrapers.debridio.settings.DEBRIDIO_PROVIDER_KEY", "key"),
            patch(
                "comet.scrapers.debridio.debridio_config.get_config",
                return_value="config",
            ),
        ):
            torrents = await scraper.scrape(REQUEST)

        self.assertEqual(
            [torrent["title"] for torrent in torrents], ["First.Movie", "Second.Movie"]
        )
        self.assertEqual([torrent["seeders"] for torrent in torrents], [12, None])
