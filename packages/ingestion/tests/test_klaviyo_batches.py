"""Conversion lookups across sparse pages, through the installed REST paginator."""

import re
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.windowed import load
from analytics_ingestion.klaviyo.api import documents, rest_client
from analytics_ingestion.klaviyo.events import AGGREGATE
from analytics_ingestion.klaviyo.source import KLAVIYO
from tests.klaviyo_fakes import (
    WINDOW,
    FakeKlaviyo,
    Page,
    attribution,
    environment,
    event,
    metric,
    rows,
)
from tests.source_environment import KLAVIYO_KEY


def lookups(api: FakeKlaviyo) -> list[list[str]]:
    return [
        re.findall(r'"([^"]+)"', parse_qs(url.query)["filter"][0])
        for request in api.requests
        if (url := urlsplit(request.url or "")).path == "/api/profiles"
    ]


@pytest.mark.parametrize("count", [0, 1, 99, 100, 101, 205])
def test_sparse_profiles_share_requests_and_flush_on_an_empty_last_page(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, count: int
) -> None:
    pages: list[Page] = [
        {
            "data": [
                event(f"E{i}", [f"A{i}"], profile=f"P{i}"),
                event(f"O{i}", [], "open", "skip"),
            ],
            "included": [attribution(f"A{i}", f"E{i}")],
        }
        for i in range(count)
    ]
    pages.append([])
    api = FakeKlaviyo({"events": pages}).install(monkeypatch)
    for _attempt in range(2 if count == 101 else 1):
        api.requests.clear()
        result = load(
            KLAVIYO,
            environment(tmp_path),
            WINDOW,
            ["events", "profiles", "event_attributions"],
        )
        assert api.paths().count("/api/events") == count + 1
        batches = lookups(api)
        assert [len(batch) for batch in batches] == [
            min(100, count - i) for i in range(0, count, 100)
        ]
        assert {key for batch in batches for key in batch} == {
            f"P{i}" for i in range(count)
        }
        assert result["events_rows"] == 2 * count
        if count:
            assert sorted(
                rows(
                    tmp_path,
                    """
                select e.id, p.id, a.id from raw_klaviyo.events e
                join raw_klaviyo.profiles p on p.id=e.profile_id
                join raw_klaviyo.event_attributions a on e.id=a.event_id
            """,
                )
            ) == sorted((f"E{i}", f"P{i}", f"A{i}") for i in range(count))


def test_dense_page_sends_full_batches_before_reading_more(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pages: list[Page] = [
        [event(str(i), [], profile=f"P{i:03}") for i in range(225)],
        [event("extra", [], profile="P224")],
    ]
    api = FakeKlaviyo({"events": pages}).install(monkeypatch)
    _ = load(KLAVIYO, environment(tmp_path), WINDOW, ["profiles"])
    assert [len(batch) for batch in lookups(api)] == [100, 100, 25]
    assert api.paths() == [
        "/api/events",
        "/api/profiles",
        "/api/profiles",
        "/api/events",
        "/api/profiles",
    ]


@pytest.mark.parametrize("name", ["events", "event_attributions"])
def test_unselected_profiles_never_need_lookups(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    api = FakeKlaviyo({"events": [[event("E", [])]]}).install(monkeypatch)
    _ = load(KLAVIYO, environment(tmp_path, {"api_key": KLAVIYO_KEY}), WINDOW, [name])
    assert api.paths() == ["/api/events"]


def test_aggregate_refusal_after_a_page_fails_the_whole_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(
        tmp_path,
        {
            "included_metric_ids": "PO1",
            "api_key": KLAVIYO_KEY,
            "conversion_metric_id": "PO1",
        },
    )
    api = FakeKlaviyo(
        {"events@PO1": [[event("E1", [])], []]},
        failures={"events@PO1": [None, (400, AGGREGATE)]},
    ).install(monkeypatch)
    with pytest.raises(PipelineStepFailed, match=AGGREGATE):
        _ = load(KLAVIYO, env, WINDOW, ["events", "profiles"])
    assert not lookups(api)
    _ = FakeKlaviyo({"events@PO1": [[event("E2", [])]]}).install(monkeypatch)
    _ = load(KLAVIYO, env, WINDOW, ["events"])
    assert rows(tmp_path, "select id from raw_klaviyo.events") == [("E2",)]


def test_failed_chain_discards_pending_ids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(tmp_path)
    api = FakeKlaviyo({"events": [[event("E1", [])], {"data": "bad"}]}).install(
        monkeypatch
    )
    with pytest.raises(PipelineStepFailed, match="malformed data"):
        _ = load(KLAVIYO, env, WINDOW, ["profiles"])
    assert not lookups(api)
    api = FakeKlaviyo({"events": [[event("E2", [], profile="P2")]]}).install(
        monkeypatch
    )
    _ = load(KLAVIYO, env, WINDOW, ["profiles"])
    assert lookups(api) == [["P2"]]


@pytest.mark.parametrize("include", [True, False])
def test_each_metric_chain_flushes_even_with_empty_neighbors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, include: bool
) -> None:
    api = FakeKlaviyo(
        {
            "metrics": [[metric("PO1"), metric("O")]],
            "events@PO1": [[event("E1", [])], [event("E2", [], profile="P2")]],
            "events@O": [[]],
        }
    ).install(monkeypatch)
    settings = (
        {"included_metric_ids": "O,PO1"} if include else {"excluded_metric_ids": "M"}
    )
    env = environment(
        tmp_path, {**settings, "api_key": KLAVIYO_KEY, "conversion_metric_id": "PO1"}
    )
    _ = load(KLAVIYO, env, WINDOW, ["profiles"])
    assert lookups(api) == [["P1", "P2"]]


@pytest.mark.parametrize(
    "page", [[], [None], [{}], [{"data": [], "links": {"next": "more"}}]]
)
def test_malformed_or_truncated_pagination_is_not_an_empty_success(
    monkeypatch: pytest.MonkeyPatch, page: list[object]
) -> None:
    client = rest_client(KLAVIYO_KEY)

    def paginate(*_: object, **__: object) -> Iterator[list[object]]:
        yield page

    monkeypatch.setattr(client, "paginate", paginate)
    with pytest.raises(ValueError, match="Klaviyo"):
        _ = list(documents(client, "events"))
