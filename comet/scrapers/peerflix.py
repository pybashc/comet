import re

from comet.core.logger import log_scraper_error
from comet.core.models import DEFAULT_PEERFLIX_URL
from comet.scrapers.base import BaseScraper
from comet.scrapers.helpers.stremio import fetch_streams, parse_torrent
from comet.scrapers.models import ScrapeRequest
from comet.utils.formatting import size_to_bytes

SEEDERS = re.compile(r"👤\s*(\d{1,10})\b")
SIZE = re.compile(r"💾\s*(\d{1,12}(?:\.\d+)? [KMGT]?B)\b", re.IGNORECASE)


class PeerflixScraper(BaseScraper):
    BASE_URL = DEFAULT_PEERFLIX_URL

    @staticmethod
    def _parse_stream(stream):
        if not isinstance(stream, dict) or not isinstance(stream.get("sources"), list):
            return None

        text = stream.get("title") or stream.get("description")
        if not isinstance(text, str) or not text.strip():
            return None

        lines = text.strip().splitlines()
        metadata, _, provider = lines[-1].partition("🌐")
        provider = provider.strip()
        tracker = "Peerflix"
        if provider and provider != tracker:
            tracker += f"|{provider}"

        # Older instances provide exact counts and byte sizes separately.
        seeders = stream.get("seed")
        if seeders is None and (match := SEEDERS.search(metadata)):
            seeders = int(match.group(1))
        size = stream.get("sizebytes")
        if size is None and (match := SIZE.search(metadata)):
            size = size_to_bytes(match.group(1))

        return parse_torrent(
            {**stream, "filename": lines[0], "size": size}, tracker, seeders
        )

    async def scrape(self, request: ScrapeRequest):
        url = self.url or self.BASE_URL
        try:
            streams = await fetch_streams(self.session, url, request)
        except Exception as e:
            self.search_failed = True
            log_scraper_error("Peerflix", url, request.media_id, e)
            return []

        return [
            torrent for stream in streams if (torrent := self._parse_stream(stream))
        ]
