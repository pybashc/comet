import base64
import re

from comet.core.logger import log_scraper_error
from comet.scrapers.base import BaseScraper
from comet.scrapers.helpers.stremio import fetch_streams, parse_torrent
from comet.scrapers.models import ScrapeRequest
from comet.utils.formatting import size_to_bytes

# Cauldron requires an inline configuration even for direct P2P streams.
P2P_CONFIG = base64.urlsafe_b64encode(b'{"providers":[]}').decode().rstrip("=")
SIZE_PATTERN = re.compile(r"^Size: (\d{1,12}(?:\.\d+)? [KMGT]?B)$", re.MULTILINE)


class CauldronScraper(BaseScraper):
    @staticmethod
    def _parse_stream(stream):
        hints = stream.get("behaviorHints")
        if not isinstance(hints, dict):
            hints = {}
        tracker = "Cauldron"
        indexer = hints.get("indexer")
        if isinstance(indexer, str) and indexer.strip():
            tracker += f"|{indexer.strip()}"

        # Cauldron puts the release name and rounded size in its display title.
        title = stream.get("title")
        if not isinstance(title, str):
            title = ""
        if not stream.get("filename"):
            stream = {**stream, "filename": title.partition("\n")[0]}
        torrent = parse_torrent(stream, tracker, hints.get("seeders"))
        if torrent is not None and torrent["size"] is None:
            match = SIZE_PATTERN.search(title)
            if match:
                torrent["size"] = size_to_bytes(match.group(1))
        return torrent

    async def scrape(self, request: ScrapeRequest):
        try:
            streams = await fetch_streams(
                self.session, f"{self.url}/{P2P_CONFIG}", request
            )
        except Exception as e:
            self.search_failed = True
            log_scraper_error("Cauldron", self.url, request.media_id, e)
            return []

        return [
            torrent for stream in streams if (torrent := self._parse_stream(stream))
        ]
