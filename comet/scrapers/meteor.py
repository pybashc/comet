from comet.core.logger import log_scraper_error
from comet.scrapers.base import BaseScraper
from comet.scrapers.helpers.stremio import fetch_streams, parse_torrent
from comet.scrapers.models import ScrapeRequest


class MeteorScraper(BaseScraper):
    async def scrape(self, request: ScrapeRequest):
        try:
            streams = await fetch_streams(self.session, self.url, request)
        except Exception as e:
            self.search_failed = True
            log_scraper_error("Meteor", self.url, request.media_id, e)
            return []

        torrents = []
        for stream in streams:
            hints = stream.get("behaviorHints")
            if not isinstance(hints, dict):
                continue
            torrent = parse_torrent(stream, "Meteor", hints.get("seeders"))
            if torrent is not None:
                torrents.append(torrent)
        return torrents
