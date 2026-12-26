import json
import unittest
from unittest.mock import AsyncMock, MagicMock

from comet.scrapers.models import ScrapeRequest
from comet.scrapers.trovesearch import TroveSearchScraper, _search_items


def page(items, *chunks, failed=False):
    data = {"items": items, "resourceType": "magnet", "searchFailed": failed}
    record = "9:" + json.dumps([{"children": data}])
    return "".join(
        f"<script>self.__next_f.push({json.dumps([1, chunk])})</script>"
        for chunk in (*chunks, record[:16], record[16:])
    )


class TroveSearchTests(unittest.IsolatedAsyncioTestCase):
    def test_adjacent_text_records_cross_script_boundaries(self):
        title = "Léon"
        first = "magnet:?xt=urn:btih:" + "a" * 40
        second = "magnet:?xt=urn:btih:" + "b" * 40
        body = page(
            [
                {"title": "$1f", "resource_url": "$20"},
                {"title": "Other", "resource_url": "$21"},
            ],
            f'1:"metadata"\n1f:T{len(title.encode()):x},',
            f"{title}20:T{len(first):x},{first}21:T{len(second):x},{second[:10]}",
            second[10:],
        )
        self.assertEqual(
            _search_items(body),
            [
                {"title": title, "resource_url": first},
                {"title": "Other", "resource_url": second},
            ],
        )

    async def test_movie_uses_magnet_hash_and_deduplicates(self):
        magnet = "magnet:?dn=Film&tr=udp%3A%2F%2Ftracker.test&xt=urn:btih:" + "A" * 40
        item = {
            "resource_kind": "magnet",
            "resource_id": "b" * 40,
            "resource_url": "$1f",
            "title": "Film.1999.1080p",
            "seed": 0,
            "total_size_bytes": 5000,
            "files": [{"path": "sample.mkv", "size_bytes": 50}],
        }
        body = page(
            [
                None,
                {**item, "resource_url": "magnet:?xt=urn:btih:bad"},
                {**item, "resource_kind": "web"},
                item,
                {**item, "resource_url": magnet},
            ],
            f"1f:T{len(magnet):x},",
            magnet,
        )
        session = MagicMock()
        response = session.get.return_value.__aenter__.return_value
        response.status = 200
        response.text = AsyncMock(return_value=body)
        scraper = TroveSearchScraper(None, session, "https://trove.test")
        request = ScrapeRequest(
            media_type="movie",
            media_id="tt123",
            media_only_id="tt123",
            title="Film",
            year=1999,
        )
        results = await scraper.scrape(request)
        session.get.assert_called_once_with(
            "https://trove.test/search", params={"q": "Film 1999", "type": "magnet"}
        )
        self.assertEqual(
            results,
            [
                {
                    "title": item["title"],
                    "infoHash": "a" * 40,
                    "fileIndex": None,
                    "seeders": 0,
                    "size": 5000,
                    "tracker": "TroveSearch",
                    "sources": ["udp://tracker.test"],
                }
            ],
        )

    async def test_episode_keeps_successful_alias(self):
        scraper = TroveSearchScraper(None, None, "https://trove.test")
        record = {"infoHash": "c" * 40, "fileIndex": None}
        scraper._search = AsyncMock(side_effect=[RuntimeError("HTTP 503"), [record]])
        req = ScrapeRequest(
            media_type="series",
            media_id="kitsu:1:2",
            media_only_id="1",
            title="Show",
            search_titles=("Show", "Alias"),
            season=1,
            episode=2,
        )
        self.assertEqual(await scraper.scrape(req), [record])
        scraper._search.assert_any_await("Alias S01E02")

    def test_failed_or_missing_results_are_distinct_from_empty(self):
        self.assertEqual(_search_items(page([])), [])
        for body in ("<html>unavailable</html>", page([], failed=True)):
            with self.assertRaises(ValueError):
                _search_items(body)
