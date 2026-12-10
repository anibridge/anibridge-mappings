import asyncio
import json

import pytest

from anibridge_mappings.core.graph import IdMappingGraph
from anibridge_mappings.core.meta import SourceMeta, SourceType
from anibridge_mappings.sources.anilist import AnilistSource


class _FakeResponse:
    def __init__(self, *, status: int, payload: dict, headers: dict | None = None):
        self.status = status
        self._payload = payload
        self.headers = headers or {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def raise_for_status(self) -> None:
        if self.status >= 400 and self.status != 429:
            raise RuntimeError("http error")

    async def json(self) -> dict:
        return self._payload

    async def text(self) -> str:
        return json.dumps(self._payload)


class _FakeSession:
    def __init__(self, responses: list[_FakeResponse]):
        self._responses = responses
        self.requests: list[dict] = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def post(self, url: str, json: dict):
        assert url == AnilistSource.API_URL
        self.requests.append(json)
        return self._responses.pop(0)


def test_anilist_session_kwargs_and_batch_size() -> None:
    source = AnilistSource(batch_size=0)
    kwargs = source._session_kwargs()

    assert source._batch_size == 1
    assert AnilistSource(batch_size=51)._batch_size == 50
    assert kwargs["headers"]["Content-Type"] == "application/json"


def test_anilist_fetch_missing_parses_results_and_handles_rate_limit(
    monkeypatch,
) -> None:
    source = AnilistSource(batch_size=2)

    responses = [
        _FakeResponse(status=429, payload={}, headers={"Retry-After": "7"}),
        _FakeResponse(
            status=200,
            payload={
                "data": {
                    "batch1": {
                        "media": [
                            {
                                "id": 1,
                                "episodes": 12,
                                "format": "TV",
                                "seasonYear": 2020,
                                "duration": 24,
                                "title": {
                                    "romaji": "Title One",
                                    "english": "Title One EN",
                                    "native": None,
                                    "userPreferred": "Title One",
                                },
                                "synonyms": ["Title One Alt"],
                            },
                            {
                                "id": 2,
                                "episodes": 1,
                                "format": "MOVIE",
                                "seasonYear": 2021,
                                "duration": 100,
                                "title": {
                                    "romaji": "Movie Two",
                                    "english": None,
                                    "native": None,
                                    "userPreferred": "Movie Two",
                                },
                                "synonyms": [],
                            },
                        ]
                    },
                    "batch2": {"media": []},
                }
            },
        ),
    ]

    session = _FakeSession(responses)
    monkeypatch.setattr(
        "anibridge_mappings.sources.anilist.aiohttp.ClientSession",
        lambda **kwargs: session,
    )
    sleeps = []

    async def _fake_sleep(delay: float) -> None:
        sleeps.append((len(session.requests), delay))

    monkeypatch.setattr("anibridge_mappings.sources.anilist.asyncio.sleep", _fake_sleep)

    result = asyncio.run(source._fetch_missing([("1", None), ("2", None), ("3", None)]))

    assert sleeps == [(1, 8)]
    assert session.requests[0] == session.requests[1]
    by_id = {entry_id: scope for entry_id, scope, _cacheable in result}
    scope_1 = by_id["1"]
    scope_2 = by_id["2"]
    assert scope_1 is not None and scope_1[None].episodes == 12
    assert scope_2 is not None and scope_2[None].episodes == 1
    assert scope_1[None].titles == ("Title One", "Title One EN")
    meta_2 = scope_2[None]
    assert meta_2 is not None
    assert meta_2.type is not None and meta_2.type.value == "movie"
    assert meta_2.titles == ("Movie Two",)
    assert by_id["3"] is None


def test_anilist_splits_and_paces_cold_scan(monkeypatch) -> None:
    responses = [
        _FakeResponse(
            status=200,
            payload={"data": {f"batch{i + 1}": {"media": []} for i in range(count)}},
        )
        for count in (15, 15, 11)
    ]
    session = _FakeSession(responses)
    monkeypatch.setattr(
        "anibridge_mappings.sources.anilist.aiohttp.ClientSession",
        lambda **kwargs: session,
    )
    sleeps = []

    async def _fake_sleep(delay: float) -> None:
        sleeps.append((len(session.requests), delay))

    monkeypatch.setattr("anibridge_mappings.sources.anilist.asyncio.sleep", _fake_sleep)

    ids = [str(i) for i in range(1, 2002)]
    entries = [(entry_id, None) for entry_id in ids] + [("1", "duplicate scope")]
    results = asyncio.run(AnilistSource()._fetch_missing(entries))

    assert results == [(entry_id, None, True) for entry_id in sorted(ids)]
    assert sleeps == [(1, 31), (2, 31)]
    assert [req["query"].count(": Page(") for req in session.requests] == [15, 15, 11]
    requested_ids = []
    for request in session.requests:
        assert request["variables"]["perPage"] == 50
        for key, batch in request["variables"].items():
            if key.startswith("ids_"):
                assert 1 <= len(batch) <= 50
                requested_ids.extend(str(entry_id) for entry_id in batch)
    assert requested_ids == sorted(ids)


def test_anilist_logs_http_error_body(monkeypatch, caplog) -> None:
    error = "Query costs 40; the rate limit allows at most 30 per 1 minute(s)."
    session = _FakeSession(
        [_FakeResponse(status=400, payload={"errors": [{"message": error}]})]
    )
    monkeypatch.setattr(
        "anibridge_mappings.sources.anilist.aiohttp.ClientSession",
        lambda **kwargs: session,
    )

    with pytest.raises(RuntimeError, match="http error"):
        asyncio.run(AnilistSource()._fetch_missing([("1", None)]))

    assert len(session.requests) == 1
    assert error in caplog.text


@pytest.mark.parametrize(
    ("payload", "error"),
    [
        (
            {"data": {"batch1": {"media": []}}, "errors": [{"message": "unavailable"}]},
            "unavailable",
        ),
        ({"data": {}}, r"missing batch1\.media"),
    ],
)
def test_anilist_errors_do_not_become_missing_ids(monkeypatch, payload, error) -> None:
    session = _FakeSession([_FakeResponse(status=200, payload=payload)])
    monkeypatch.setattr(
        "anibridge_mappings.sources.anilist.aiohttp.ClientSession",
        lambda **kwargs: session,
    )

    with pytest.raises(RuntimeError, match=error):
        asyncio.run(AnilistSource()._fetch_missing([("1", None)]))


def test_anilist_collect_metadata_uses_eligible_ids(monkeypatch) -> None:
    source = AnilistSource()
    asyncio.run(source.prepare())

    async def _fake_fetch_missing(entry_ids):
        return [
            (entry_id, {None: source_meta}, True)
            for entry_id, _scope in entry_ids
            for source_meta in []
        ]

    # one valid and one invalid provider to exercise _eligible_ids filtering
    graph = IdMappingGraph()
    graph.add_edge(("anilist", "11", None), ("mal", "9", None))

    async def _fixed_fetch(entry_ids):
        assert entry_ids == [("11", None)]
        return [("11", {None: SourceMeta(type=SourceType.TV, episodes=13)}, True)]

    monkeypatch.setattr(source, "_fetch_missing", _fixed_fetch)

    store = asyncio.run(source.collect_metadata(graph))
    anilist_meta = store.peek("anilist", "11", None)
    assert anilist_meta is not None and anilist_meta.episodes == 13
