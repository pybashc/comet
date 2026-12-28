import re

from comet.core.logger import logger
from comet.scrapers.models import ScrapeRequest, ScrapeResult


async def _response_error(response) -> str:
    detail = ""
    try:
        body = await response.json()
    except Exception:
        body = None
    if isinstance(body, dict):
        detail = body.get("reason") or body.get("error") or ""
        retry_after = body.get("retryAfterSeconds")
        if retry_after is not None:
            detail = f"{detail} (retry after {retry_after}s)".strip()
    if not detail:
        try:
            detail = (await response.text()).strip()[:200]
        except Exception:
            detail = ""
    return f"HTTP {response.status}: {detail}" if detail else f"HTTP {response.status}"


async def fetch_streams(session, url: str, request: ScrapeRequest) -> list[dict]:
    request_url = f"{url}/stream/{request.media_type}/{request.media_id}.json"
    async with session.get(request_url) as response:
        if response.status == 404:
            logger.warning(f"Stremio addon returned 404 for {request_url}")
            return []
        if response.status != 200:
            raise RuntimeError(await _response_error(response))
        payload = await response.json()

    streams = payload.get("streams") if isinstance(payload, dict) else None
    if not isinstance(streams, list):
        raise ValueError("Stremio response missing streams list")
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
