import re

from comet.core.logger import log_scraper_error
from comet.scrapers.base import BaseScraper
from comet.scrapers.helpers.stremio import fetch_streams, parse_torrent
from comet.scrapers.models import ScrapeRequest

PROVIDER_PATTERN = re.compile(r"🔗\s*(?:💾\s*)?([^\n👥]+)")


class IlCorsaroViolaScraper(BaseScraper):
    async def scrape(self, request: ScrapeRequest):
        try:
            streams = await fetch_streams(self.session, self.url, request)
        except Exception as e:
            self.search_failed = True
            log_scraper_error("IlCorsaroViola", self.url, request.media_id, e)
            return []

        torrents = []
        for stream in streams:
            meta = stream.get("_meta")
            seeders = meta.get("seeders") if isinstance(meta, dict) else None
            title = stream.get("title")
            match = PROVIDER_PATTERN.search(title) if isinstance(title, str) else None
            tracker = "IlCorsaroViola"
            if match:
                tracker += f"|{match.group(1).strip()}"
            torrent = parse_torrent(stream, tracker, seeders)
            if torrent is not None:
                torrents.append(torrent)
        return torrents
