"""Metadata provider that fetches AniList episode counts."""

import asyncio
from logging import getLogger
from typing import Any

import aiohttp

from anibridge_mappings.core.meta import SourceMeta, SourceType, normalize_titles
from anibridge_mappings.sources.base import CachedMetadataSource

log = getLogger(__name__)


class AnilistSource(CachedMetadataSource):
    """Collect AniList episode counts via batched GraphQL queries."""

    API_URL = "https://graphql.anilist.co"
    BATCH_SIZE = 50
    PAGES_PER_REQUEST = 15
    RATE_LIMIT_PER_MINUTE = 30
    CACHE_VERSION = 4

    provider_key = "anilist"
    cache_filename = "anilist.json"

    def __init__(self, batch_size: int = BATCH_SIZE) -> None:
        """Initialize the AnilistSource.

        Args:
            batch_size (int): Maximum IDs per AniList page query.
        """
        super().__init__(concurrency=1)
        self._batch_size = min(self.BATCH_SIZE, max(1, batch_size))

    def _session_kwargs(self) -> dict[str, Any]:
        """Return aiohttp session settings for AniList requests."""
        return {
            "headers": {
                "Content-Type": "application/json",
                "Accept": "application/json",
            }
        }

    async def _request_pages(
        self, session: aiohttp.ClientSession, payload: dict[str, Any]
    ) -> dict[str, Any]:
        """Fetch the requested pages, backing off and retrying on HTTP 429."""
        while True:
            async with session.post(self.API_URL, json=payload) as response:
                if response.status != 429:
                    if response.status >= 400:
                        log.error(
                            "AniList HTTP %d: %s",
                            response.status,
                            (await response.text())[:500],
                        )
                    response.raise_for_status()
                    raw = await response.json()
                    data = raw.get("data")
                    if raw.get("errors") or not isinstance(data, dict):
                        detail = raw.get("errors") or "missing data"
                        raise RuntimeError(f"AniList GraphQL request failed: {detail}")
                    return data

                retry = int(response.headers.get("Retry-After", "60")) + 1
            log.warning("AniList rate limit hit; sleeping %s seconds", retry)
            await asyncio.sleep(retry)

    async def _fetch_missing(
        self,
        entry_ids: list[tuple[str, str | None]],
    ) -> list[tuple[str, dict[str | None, SourceMeta] | None, bool]]:
        """Fetch AniList metadata for the given IDs using alias batching."""
        if not entry_ids:
            return []

        # Deduplicate by base ID; scope does not change AniList metadata fetch.
        base_ids = sorted({entry_id for entry_id, _scope in entry_ids})

        # Split IDs into simple batches that match AniList perPage constraints.
        simple_batches: list[list[str]] = [
            base_ids[i : i + self._batch_size]
            for i in range(0, len(base_ids), self._batch_size)
        ]

        # Each Page alias costs one rate-limit unit. Keep a request to half of
        # the current minute's quota so two full batches fit in the window.
        pages_per_request = self.PAGES_PER_REQUEST

        results: list[tuple[str, dict[str | None, SourceMeta] | None, bool]] = []

        async with aiohttp.ClientSession(**self._session_kwargs()) as session:
            # Process groups of simple_batches per HTTP request.
            for start in range(0, len(simple_batches), pages_per_request):
                multi_batches = simple_batches[start : start + pages_per_request]

                # Build variable definitions and values.
                var_defs = ["$perPage: Int!"]
                variables: dict[str, Any] = {"perPage": self._batch_size}
                query_sections: list[str] = []

                # For each batch of IDs, create an aliased Page block.
                for idx, batch in enumerate(multi_batches):
                    alias = f"batch{idx + 1}"
                    ids_var = f"ids_{idx + 1}"

                    var_defs.append(f"${ids_var}: [Int!]!")
                    variables[ids_var] = [int(eid) for eid in batch]

                    query_sections.append(
                        f"""
                        {alias}: Page(page: 1, perPage: $perPage) {{
                            media(id_in: ${ids_var}, type: ANIME) {{
                                id
                                episodes
                                format
                                seasonYear
                                duration
                                title {{
                                    romaji
                                    english
                                    native
                                }}
                            }}
                        }}
                        """
                    )

                query = f"""
                query ({", ".join(var_defs)}) {{
                    {" ".join(query_sections)}
                }}
                """

                payload = {
                    "query": query,
                    "variables": variables,
                }

                data = await self._request_pages(session, payload)

                # For each alias/batch, map IDs back to entries and build SourceMeta.
                for idx, batch in enumerate(multi_batches):
                    alias = f"batch{idx + 1}"
                    page = data.get(alias)
                    if not isinstance(page, dict) or not isinstance(
                        media_entries := page.get("media"), list
                    ):
                        raise RuntimeError(f"AniList response is missing {alias}.media")

                    by_id = {
                        str(entry["id"]): entry
                        for entry in media_entries
                        if entry.get("id") is not None
                    }

                    for entry_id in batch:
                        entry = by_id.get(entry_id)

                        if not entry:
                            results.append((entry_id, None, True))
                            continue

                        episodes = entry.get("episodes")
                        entry_format = entry.get("format")
                        media_type = (
                            SourceType.MOVIE
                            if entry_format in ("MOVIE", "MUSIC")
                            else SourceType.TV
                            if entry_format
                            in ("TV", "TV_SHORT", "OVA", "ONA", "SPECIAL")
                            else None
                        )

                        if episodes and episodes > 0:
                            title_payload = entry.get("title") or {}
                            titles: list[object] = [
                                title_payload.get(key)
                                for key in ("romaji", "english", "native")
                            ]

                            scope_meta: dict[str | None, SourceMeta] | None = {
                                None: SourceMeta(
                                    type=media_type,
                                    episodes=episodes,
                                    start_year=entry.get("seasonYear"),
                                    duration=entry.get("duration"),
                                    titles=normalize_titles(titles),
                                )
                            }
                        else:
                            # No valid episode count → treat as null mapping
                            scope_meta = None

                        results.append((entry_id, scope_meta, True))

                if start + len(multi_batches) < len(simple_batches):
                    # Pace by the cost of the completed request, not by POST count.
                    # Add one second of headroom for the server's rate-limit window.
                    await asyncio.sleep(
                        60 * len(multi_batches) / self.RATE_LIMIT_PER_MINUTE + 1
                    )

        return results
