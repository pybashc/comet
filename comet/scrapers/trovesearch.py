import json
import re
from urllib.parse import parse_qs, urlsplit

from comet.scrapers.base import (
    BaseScraper,
    deduplicate_torrents,
    gather_with_error_logging,
)
from comet.scrapers.models import ScrapeRequest, ScrapeResult
from comet.services.torrent_manager import extract_trackers_from_magnet
from comet.utils.formatting import normalize_info_hash

_PAGE_CHUNK = re.compile(r"self\.__next_f\.push\((.*?)\)</script>", re.DOTALL)
_TEXT_HEADER = re.compile(rb"([0-9a-f]+):T([0-9a-f]{1,8}),")


def _text_references(data: bytes) -> dict[str, str]:
    # Next.js can split or combine records across script tags. Text records
    # use a hex byte count and can run directly into the next record.
    strings = {}
    pos = 0
    while pos < len(data):
        header = _TEXT_HEADER.match(data, pos)
        if header is None:
            newline = data.find(b"\n", pos)
            if newline == -1:
                break
            pos = newline + 1
            continue
        end = header.end() + int(header[2], 16)
        if end > len(data):
            break
        strings["$" + header[1].decode()] = data[header.end() : end].decode()
        pos = end
    return strings


def _search_items(page: str) -> list:
    # The server renders the result list as JSON inside Next.js text chunks.
    chunks = []
    for match in _PAGE_CHUNK.finditer(page):
        try:
            chunk = json.loads(match.group(1))
        except json.JSONDecodeError:
            continue
        if (
            isinstance(chunk, list)
            and len(chunk) == 2
            and chunk[0] == 1
            and isinstance(chunk[1], str)
        ):
            chunks.append(chunk[1])

    data = "".join(chunks)
    strings = _text_references(data.encode())
    decoder = json.JSONDecoder()
    for match in re.finditer(r'\{\s*"items"\s*:\s*\[', data):
        try:
            result, _ = decoder.raw_decode(data, match.start())
        except json.JSONDecodeError:
            continue
        if result.get("resourceType") != "magnet":
            continue
        if result.get("searchFailed"):
            raise ValueError("TroveSearch reported a failed search")
        for item in result["items"]:
            if isinstance(item, dict):
                for field in ("resource_url", "title"):
                    value = item.get(field)
                    if isinstance(value, str) and value in strings:
                        item[field] = strings[value]
        return result["items"]
    raise ValueError("TroveSearch result list missing")


class TroveSearchScraper(BaseScraper):
    @staticmethod
    def _parse_item(item) -> ScrapeResult | None:
        if not isinstance(item, dict) or item.get("resource_kind") != "magnet":
            return None
        title = item.get("title")
        magnet = item.get("resource_url")
        if (
            not isinstance(title, str)
            or not title.strip()
            or not isinstance(magnet, str)
            or not magnet.startswith("magnet:?")
        ):
            return None

        # resource_id identifies the page on TroveSearch, not the torrent.
        topics = parse_qs(urlsplit(magnet).query).get("xt", [])
        for topic in topics:
            if topic.lower().startswith("urn:btih:"):
                info_hash = normalize_info_hash(topic[9:])
                if re.fullmatch(r"[0-9a-f]{40}", info_hash):
                    break
        else:
            return None

        seeders = item.get("seed")
        size = item.get("total_size_bytes")
        return {
            "title": title.strip(),
            "infoHash": info_hash,
            "fileIndex": None,
            "seeders": seeders if type(seeders) is int and seeders >= 0 else None,
            "size": size if type(size) is int and size > 0 else None,
            "tracker": "TroveSearch",
            "sources": extract_trackers_from_magnet(magnet),
        }

    async def _search(self, query: str):
        async with self.session.get(
            f"{self.url}/search", params={"q": query, "type": "magnet"}
        ) as response:
            if response.status != 200:
                raise RuntimeError(f"HTTP {response.status}")
            items = _search_items(await response.text())
        return [result for item in items if (result := self._parse_item(item))]

    async def scrape(self, request: ScrapeRequest):
        suffix = ""
        if request.media_type == "movie" and request.year:
            suffix = f" {request.year}"
        elif request.media_type == "series" and request.season is not None:
            suffix = f" S{request.season:02d}"
            if request.episode is not None:
                suffix += f"E{request.episode:02d}"

        results = await gather_with_error_logging(
            (f"TroveSearch query {title!r}", self._search(title + suffix))
            for title in dict.fromkeys(request.query_titles)
        )
        return deduplicate_torrents([item for batch in results for item in batch])
