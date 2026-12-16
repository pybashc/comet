import re

from comet.scrapers.models import ScrapeRequest, ScrapeResult


async def fetch_streams(session, url: str, request: ScrapeRequest) -> list[dict]:
    async with session.get(
        f"{url}/stream/{request.media_type}/{request.media_id}.json"
    ) as response:
        if response.status == 404:
            return []
        payload = await response.json()

    streams = payload.get("streams") if isinstance(payload, dict) else None
    if not isinstance(streams, list):
        return []
    return [stream for stream in streams if isinstance(stream, dict)]


def parse_torrent(
    stream: dict, tracker: str, seeders: int | None
) -> ScrapeResult | None:
    hints = stream.get("behaviorHints")
    if not isinstance(hints, dict):
        hints = {}

    title = hints.get("filename") or stream.get("filename")
    info_hash = stream.get("infoHash")
    sources = stream.get("sources", [])
    index = stream.get("fileIdx")
    if (
        not isinstance(title, str)
        or not title.strip()
        or not isinstance(info_hash, str)
        or not re.fullmatch(r"[a-fA-F0-9]{40}", info_hash)
        or not isinstance(sources, list)
        or not all(isinstance(source, str) for source in sources)
        or (index is not None and (type(index) is not int or index < 0))
    ):
        return None

    size = hints.get("videoSize") or stream.get("size")
    return {
        "title": title.strip(),
        "infoHash": info_hash.lower(),
        "fileIndex": index,
        "seeders": seeders if type(seeders) is int and seeders >= 0 else None,
        "size": size if type(size) is int and size > 0 else None,
        "tracker": tracker,
        "sources": sources,
    }
