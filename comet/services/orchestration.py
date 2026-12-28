import asyncio
import time

from RTN import DefaultRanking, ParsedData

from comet.core.database import encode_json_param
from comet.core.execution import get_executor
from comet.core.logger import logger
from comet.core.models import CometSettingsModel, database, settings
from comet.core.scrape import ScrapeContext
from comet.scrapers.manager import scraper_manager
from comet.scrapers.models import ScrapeRequest
from comet.services.filtering import filter_worker
from comet.services.ranking import rank_worker
from comet.services.torrent_manager import torrent_update_queue
from comet.utils.languages import select_indexer_titles
from comet.utils.media_ids import normalize_cache_media_ids
from comet.utils.parsing import (
    MediaScope,
    ensure_multi_language,
    load_cached_parsed,
    load_cached_string_list,
    resolve_media_scope,
)
from comet.utils.torrent_cache import build_torrent_cache_where, normalize_search_params


def _is_optional_int(value: object) -> bool:
    return value is None or type(value) is int


def _is_current_scrape_result(torrent: object) -> bool:
    if not isinstance(torrent, dict):
        return False

    required_keys = {
        "title",
        "infoHash",
        "fileIndex",
        "seeders",
        "size",
        "tracker",
        "sources",
    }
    return (
        required_keys <= torrent.keys()
        and isinstance(torrent["title"], str)
        and bool(torrent["title"])
        and isinstance(torrent["infoHash"], str)
        and bool(torrent["infoHash"])
        and _is_optional_int(torrent["fileIndex"])
        and _is_optional_int(torrent["seeders"])
        and _is_optional_int(torrent["size"])
        and isinstance(torrent["tracker"], str)
        and isinstance(torrent["sources"], list)
        and all(isinstance(source, str) for source in torrent["sources"])
    )


class TorrentManager:
    def __init__(
        self,
        media_type: str,
        media_full_id: str,
        media_only_id: str,
        title: str,
        year: int,
        year_end: int,
        season: int,
        episode: int,
        aliases: dict,
        remove_adult_content: bool,
        is_kitsu: bool = False,
        search_episode: int | None = None,
        search_season: int | None = None,
        cache_media_ids: list[str] | None = None,
        target_air_date: str | None = None,
        reject_unknown_episode_files: bool = False,
        media_scope: MediaScope | None = None,
    ):
        self.media_type = media_type
        self.media_id = media_full_id
        self.media_only_id = media_only_id
        self.title = title
        self.year = year
        self.year_end = year_end
        self.season = season
        self.episode = episode
        search = normalize_search_params(season, episode, search_season, search_episode)
        self.search_episode = search.episode
        self.search_season = search.season
        self.media_scope = (
            resolve_media_scope(media_type, season, episode)
            if media_scope is None
            else media_scope
        )
        self.aliases = aliases
        self.remove_adult_content = remove_adult_content
        self.is_kitsu = is_kitsu
        self.cache_media_ids = normalize_cache_media_ids(
            self.media_only_id, cache_media_ids
        )
        self.target_air_date = target_air_date
        self.reject_unknown_episode_files = reject_unknown_episode_files

        self.seen_hashes = set()
        self.torrents = {}
        self.ready_to_cache = []
        self.ranked_torrents = {}
        self.primary_cached = False
        self.live_result_timestamp = time.time()
        self.live_successful_scrapers = set()

    def _matches_requested_scope(
        self,
        parsed: ParsedData,
        *,
        reject_unknown_override: bool | None = None,
        scope_is_known: bool = False,
    ) -> bool:
        reject_unknown = (
            self.reject_unknown_episode_files
            if reject_unknown_override is None
            else reject_unknown_override
        )
        return self.media_scope.matches_parsed(
            parsed,
            self.search_season,
            self.search_episode,
            target_air_date=self.target_air_date,
            reject_unknown_episode_files=reject_unknown,
            scope_is_known=scope_is_known,
        )

    async def scrape_torrents(
        self,
        context: ScrapeContext,
    ):
        request = ScrapeRequest(
            media_type=self.media_type,
            media_id=self.media_id,
            media_only_id=self.media_only_id,
            title=self.title,
            year=self.year,
            year_end=self.year_end,
            season=self.search_season,
            episode=self.search_episode,
            context=context,
            search_titles=select_indexer_titles(
                self.title,
                self.aliases,
                settings.INDEXER_LANGUAGES,
                include_canonical=settings.INDEXER_INCLUDE_CANONICAL_TITLE,
                include_original=settings.INDEXER_INCLUDE_ORIGINAL_TITLE,
            ),
            skip_scrapers=(
                frozenset(self.live_successful_scrapers)
                if context == ScrapeContext.BACKGROUND
                else frozenset()
            ),
        )
        titles = " · ".join(f"“{title}”" for title in request.query_titles)
        logger.log(
            "SCRAPER",
            f"🔤 Indexer titles ({len(request.query_titles)}): {titles}",
        )

        async for (
            scraper_name,
            results,
            response_time,
            _outcome,
            completed_entries,
        ) in scraper_manager.scrape_all(request):
            if context == ScrapeContext.LIVE:
                self.live_successful_scrapers.update(completed_entries)
            await self.filter_manager(scraper_name, results, response_time)

        await self.cache_torrents()

        for torrent in self.ready_to_cache:
            if not self._matches_requested_scope(torrent["parsed"]):
                continue

            info_hash = torrent["infoHash"]
            self.torrents[info_hash] = {
                "fileIndex": torrent["fileIndex"],
                "title": torrent["title"],
                "seeders": torrent["seeders"],
                "size": torrent["size"],
                "tracker": torrent["tracker"],
                "sources": torrent["sources"],
                "parsed": torrent["parsed"],
                "updatedAt": self.live_result_timestamp,
            }

        # The background pass reuses this manager. Only enqueue each batch once.
        self.ready_to_cache.clear()

    async def _fetch_cached_rows(self, media_id: str):
        where_clause, params = build_torrent_cache_where(
            media_id,
            self.media_scope,
            self.search_season,
            self.search_episode,
        )
        query = (
            "SELECT media_id, season_norm, episode_norm, info_hash, file_index, title, "
            "seeders, size, tracker, sources_json, parsed_json, episode, updated_at "
            + where_clause
        )
        return await database.fetch_all(query, params)

    async def _recover_cached_parses(self, invalid):
        # Old or incomplete cache entries can still have a usable release name.
        # Apply the same title, year and adult checks as a new scrape.
        candidates = [
            {"infoHash": key, "title": row["title"]}
            for key, row in invalid.items()
            if isinstance(row["title"], str) and row["title"].strip()
        ]
        recovered = {}
        repairs = []
        for item in await self._filter_torrents(candidates):
            key = item["infoHash"]
            row = invalid[key]
            recovered[key] = item["parsed"]
            repairs.append(
                {
                    "media_id": row["media_id"],
                    "season_norm": row["season_norm"],
                    "episode_norm": row["episode_norm"],
                    "info_hash": key,
                    "title": row["title"],
                    "previous": row["parsed_json"] or "",
                    "parsed": encode_json_param(item["parsed"].model_dump()),
                }
            )

        # Preserve freshness and avoid overwriting a concurrent scrape.
        if repairs:
            try:
                await database.execute_many(
                    """
                    UPDATE torrents SET parsed_json = :parsed
                    WHERE media_id = :media_id AND info_hash = :info_hash
                      AND season_norm = :season_norm AND episode_norm = :episode_norm
                      AND title = :title AND COALESCE(parsed_json, '') = :previous
                    """,
                    repairs,
                )
            except Exception as exc:
                logger.warning(
                    f"Could not persist torrent cache repairs for {self.media_id}: {type(exc).__name__}"
                )
        logger.log(
            "SCRAPER",
            f"Rebuilt {len(recovered)}/{len(invalid)} invalid cached parses for {self.media_id}",
        )
        return recovered

    async def get_cached_torrents(self):
        rows = []
        cache_row_groups = await asyncio.gather(
            *(
                self._fetch_cached_rows(cache_media_id)
                for cache_media_id in self.cache_media_ids
            )
        )
        for cache_media_id, cache_rows in zip(self.cache_media_ids, cache_row_groups):
            if cache_rows and cache_media_id == self.media_only_id:
                self.primary_cached = True
            rows.extend(cache_rows)

        if rows:
            best_rows = {}

            def row_priority(row):
                preferred_scope = (
                    row["episode"] is None
                    if self.media_scope.is_aggregate
                    else (
                        self.search_episode is not None
                        and row["episode"] == self.search_episode
                    )
                )
                has_file_index = row["file_index"] is not None
                has_specific_title = bool(row["title"])
                updated_at = row["updated_at"] or 0
                return (
                    preferred_scope,
                    has_file_index,
                    has_specific_title,
                    updated_at,
                )

            for row in rows:
                info_hash = row["info_hash"]
                current = best_rows.get(info_hash)
                if current is None or row_priority(row) > row_priority(current):
                    best_rows[info_hash] = row

            rows = list(best_rows.values())

        parsed_by_hash = {}
        invalid = {}
        for row in rows:
            parsed = load_cached_parsed(row["parsed_json"])
            if parsed is None:
                invalid[row["info_hash"]] = row
            else:
                parsed_by_hash[row["info_hash"]] = parsed
        if invalid:
            try:
                parsed_by_hash.update(await self._recover_cached_parses(invalid))
            except Exception as exc:
                logger.warning(
                    f"Could not rebuild {len(invalid)} cached parses for {self.media_id}: {type(exc).__name__}"
                )

        for row in rows:
            parsed_data = parsed_by_hash.get(row["info_hash"])
            if parsed_data is None:
                continue
            ensure_multi_language(parsed_data)

            target_season = self.search_season
            if (
                target_season is not None
                and parsed_data.seasons
                and target_season not in parsed_data.seasons
            ):
                continue

            reject_unknown_override = (
                True
                if self.reject_unknown_episode_files and self.search_episode is not None
                else None
            )
            if not self._matches_requested_scope(
                parsed_data,
                reject_unknown_override=reject_unknown_override,
                scope_is_known=True,
            ):
                continue

            info_hash = row["info_hash"]
            self.torrents[info_hash] = {
                "fileIndex": row["file_index"],
                "title": row["title"],
                "seeders": row["seeders"],
                "size": row["size"],
                "tracker": row["tracker"],
                "sources": load_cached_string_list(row["sources_json"]),
                "parsed": parsed_data,
                "updatedAt": row["updated_at"],
            }

    def _append_cache_file_infos(self, file_infos: list[dict], torrent: dict):
        parsed = torrent["parsed"]
        cache_seasons = parsed.seasons or [
            self.search_season if self.search_season is not None else self.season
        ]
        parsed_episodes = parsed.episodes or [None]

        if self.reject_unknown_episode_files and self.search_episode is not None:
            if not self._matches_requested_scope(parsed, reject_unknown_override=True):
                return

            cache_seasons = [self.search_season]
            parsed_episodes = [self.search_episode]

        episode = None if len(parsed_episodes) > 1 else parsed_episodes[0]
        info_hash = torrent["infoHash"]
        file_index = torrent["fileIndex"]
        title = torrent["title"]
        size = torrent["size"]
        seeders = torrent["seeders"]
        tracker = torrent["tracker"]
        sources = torrent["sources"]

        for season in cache_seasons:
            file_infos.append(
                {
                    "info_hash": info_hash,
                    "index": file_index,
                    "title": title,
                    "size": size,
                    "season": season,
                    "episode": episode,
                    "parsed": parsed,
                    "seeders": seeders,
                    "tracker": tracker,
                    "sources": sources,
                }
            )

    async def cache_torrents(self):
        file_infos = []
        for torrent in self.ready_to_cache:
            self._append_cache_file_infos(file_infos, torrent)

        if file_infos:
            await torrent_update_queue.add_torrent_infos(file_infos, self.media_only_id)

    async def filter_manager(
        self,
        scraper_name: str,
        torrents: object,
        response_time: float | None = None,
    ):
        timing = f" Took {response_time:.2f}s." if response_time is not None else ""
        if not isinstance(torrents, list):
            logger.warning(
                f"Scraper {scraper_name} returned an invalid result container.{timing}"
            )
            return

        if len(torrents) == 0:
            logger.log("SCRAPER", f"Scraper {scraper_name} found 0 torrents.{timing}")
            return

        valid_torrents = [
            torrent for torrent in torrents if _is_current_scrape_result(torrent)
        ]
        if len(valid_torrents) != len(torrents):
            logger.warning(
                f"Scraper {scraper_name} returned "
                f"{len(torrents) - len(valid_torrents)} invalid torrents."
            )

        new_torrents = [
            torrent
            for torrent in valid_torrents
            if (torrent["infoHash"], torrent["title"]) not in self.seen_hashes
        ]

        self.seen_hashes.update(
            (torrent["infoHash"], torrent["title"]) for torrent in new_torrents
        )

        logger.log(
            "SCRAPER",
            f"Scraper {scraper_name} found {len(torrents)} torrents, "
            f"{len(new_torrents)} new.{timing}",
        )

        if not new_torrents:
            return

        self.ready_to_cache.extend(await self._filter_torrents(new_torrents))

    async def _filter_torrents(self, torrents):
        loop = asyncio.get_running_loop()
        chunk_size = 20
        tasks = [
            loop.run_in_executor(
                get_executor(),
                filter_worker,
                torrents[i : i + chunk_size],
                self.title,
                self.year,
                self.year_end,
                self.media_type,
                self.aliases,
                self.remove_adult_content,
            )
            for i in range(0, len(torrents), chunk_size)
        ]
        results = await asyncio.gather(*tasks)
        return [item for batch in results for item in batch]

    async def rank_torrents(
        self,
        rtn_settings: CometSettingsModel,
        rtn_ranking: DefaultRanking,
        max_results_per_resolution: int,
        max_size: int,
        remove_trash: int,
    ):
        loop = asyncio.get_running_loop()
        ranked_torrents = await loop.run_in_executor(
            get_executor(),
            rank_worker,
            self.torrents,
            rtn_settings,
            rtn_ranking,
            max_results_per_resolution,
            max_size,
            remove_trash,
        )
        if self.media_scope.is_aggregate:
            ranked_torrents = sorted(
                ranked_torrents,
                key=lambda info_hash: self.media_scope.granularity_priority(
                    self.torrents[info_hash]["parsed"]
                ),
                reverse=True,
            )
        self.ranked_torrents = ranked_torrents
