"""Rivo reads its windowed lists by time and its snapshots in full, paging
every list by id."""

import json
from datetime import UTC, date, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import dagster as dg
import pytest
import requests

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.windowed import load
from analytics_ingestion.rivo.source import RIVO
from tests.client_files import client
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import raw_rows
from tests.source_environment import RIVO_KEY, write_settings

JOB_NAME = "rivo_load"
build_definitions = for_source("rivo")

HOST = "developer-api.rivo.io"
PREFIX = "/merchant_api/v1/"
START = datetime(2026, 11, 18, 7, tzinfo=UTC)
END = datetime(2026, 11, 19, 7, tzinfo=UTC)
DATABASE = "state/rivo/local/rivo.duckdb"
WINDOWS = {
    "points_events": "applied_at",
    "widget_events": "time_at",
    "analytics/metrics": "started_at",
}
Record = dict[str, object]


class FakeRivo:
    """Rivo's merchant lists: records ascending by id after
    ``pagination[since_id]``, ``pagination[limit]`` a page, filtered by
    ``filters[<field>][gte|lt]``. Its ``links.next`` switches to page
    numbers, as Rivo's does, so a client that follows it fails."""

    def __init__(self, lists: dict[str, list[Record]]) -> None:
        self.lists = lists
        self.asked: list[requests.PreparedRequest] = []

    def install(self, adapter: ThrottledAdapter) -> "FakeRivo":
        _ = adapter(HOST, self.answer)
        return self

    def answer(self, request: requests.PreparedRequest) -> str:
        self.asked.append(request)
        url = urlsplit(request.url or "")
        path = url.path.removeprefix(PREFIX)
        asked = {name: values[0] for name, values in parse_qs(url.query).items()}
        assert "pagination[page]" not in asked
        found = self.lists.get(path, [])
        if (field := WINDOWS.get(path)) is not None:
            low = asked[f"filters[{field}][gte]"]
            high = asked[f"filters[{field}][lt]"]
            found = [r for r in found if low <= str(_attributes(r)[field]) < high]
        since = asked["pagination[since_id]"]
        after = [
            r
            for r in sorted(found, key=_id)
            if since == "0" or _id(r) > since.zfill(40)
        ]
        page = after[: int(asked["pagination[limit]"])]
        nxt = f"https://{HOST}{PREFIX}{path}?pagination[per_page]=25&pagination[page]=2"
        return json.dumps({"links": {"next": nxt}, "data": page})

    def queries(self, path: str) -> list[dict[str, list[str]]]:
        return [
            parse_qs(urlsplit(r.url or "").query)
            for r in self.asked
            if urlsplit(r.url or "").path == PREFIX + path
        ]


def _attributes(record: Record) -> dict[str, object]:
    value = json_object(record["attributes"])
    assert value is not None
    return value


def _id(record: Record) -> str:
    return str(record["id"]).zfill(40)


def record(kind: str, key: object, **attributes: object) -> Record:
    return {"type": kind, "id": key, "attributes": attributes}


CUSTOMER = {"id": 5550001, "email": "buyer@example.com", "points_tally": 120}


def event(
    key: int, applied: str = "2026-11-18T10:00:00.000Z", revoked: str | None = None
) -> Record:
    return record(
        "points_event",
        key,
        id=[53859319979, key],
        points_amount=50,
        points_diff=50,
        credits_amount="0.0",
        source="order_placed",
        title="Placed an order",
        order_id=6000001,
        applied_at=applied,
        approved_at=applied,
        revoked_at=revoked,
        customer=CUSTOMER,
        something_new="dropped",
    )


def customer(key: int, points: int = 120) -> Record:
    return record(
        "customer",
        key,
        id=key,
        email="buyer@example.com",
        loyalty_status="member",
        points_tally=points,
        total_spent=189.5,
        shopify_tags=["vip"],
        remote_updated_at="2026-11-01T00:00:00.000Z",
        points_expire_at="October 06, 2027",
    )


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(root / DATABASE, sql)


@pytest.fixture(autouse=True)
def small_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("analytics_ingestion.rivo.source.PAGE_SIZE", 2)


def test_a_window_reads_points_events_applied_in_it_page_by_page_by_id(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    events = [event(11), event(12), event(13), event(14, "2026-11-19T08:00:00.000Z")]
    fake = FakeRivo({"points_events": events}).install(throttled_adapter)

    report = load(RIVO, write_settings(tmp_path), (START, END), ["points_events"])

    assert report["points_events_rows"] == 3
    assert fake.asked[0].headers["Authorization"] == RIVO_KEY
    assert [q["pagination[since_id]"] for q in fake.queries("points_events")] == [
        ["0"],
        ["12"],
    ]
    assert fake.queries("points_events")[0]["filters[applied_at][gte]"] == [
        "2026-11-18T07:00:00Z"
    ]
    assert rows(
        tmp_path,
        "select id, customer__id, points_diff, source, order_id, applied_at "
        "from raw_rivo.points_events order by id",
    ) == [
        (
            key,
            5550001,
            50,
            "order_placed",
            6000001,
            datetime(2026, 11, 18, 10, tzinfo=UTC),
        )
        for key in (11, 12, 13)
    ]


def test_a_revoked_event_read_again_keeps_one_row_with_its_revocation(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    env = write_settings(tmp_path)
    _ = FakeRivo({"points_events": [event(11)]}).install(throttled_adapter)
    _ = load(RIVO, env, (START, END), ["points_events"])
    revoked = event(11, revoked="2026-11-25T00:00:00.000Z")
    _ = FakeRivo({"points_events": [revoked]}).install(throttled_adapter)

    _ = load(RIVO, env, (START, END), ["points_events"])

    assert rows(tmp_path, "select id, revoked_at from raw_rivo.points_events") == [
        (11, datetime(2026, 11, 25, tzinfo=UTC))
    ]


def test_snapshots_ignore_the_window_and_drop_what_rivo_no_longer_has(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    env = write_settings(tmp_path)
    three = [customer(5550001), customer(5550002), customer(5550003)]
    _ = FakeRivo({"customers": three}).install(throttled_adapter)
    _ = load(RIVO, env, (START, END), ["customers"])
    fake = FakeRivo({"customers": [customer(5550001, 80), customer(5550003)]})
    _ = fake.install(throttled_adapter)

    report = load(RIVO, env, (START, END), ["customers"])

    assert report["customers_rows"] == 2
    asked = fake.queries("customers")
    assert all(not any(k.startswith("filters") for k in q) for q in asked)
    assert rows(
        tmp_path,
        "select id, points_tally, total_spent, shopify_tags, points_expire_at "
        "from raw_rivo.customers order by id",
    ) == [
        (5550001, 80, 189.5, '["vip"]', date(2027, 10, 6)),
        (5550003, 120, 189.5, '["vip"]', date(2027, 10, 6)),
    ]


def test_widget_events_page_by_their_uuid(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    ids = ["000024b5-80a2", "0018c46c-f4a5", "b5bcb7ec-73c8"]
    events = [
        record(
            "widget_event", key, action_type="view", time_at="2026-11-18T23:52:23.000Z"
        )
        for key in ids
    ]
    fake = FakeRivo({"widget_events": events}).install(throttled_adapter)

    _ = load(RIVO, write_settings(tmp_path), (START, END), ["widget_events"])

    assert fake.queries("widget_events")[1]["pagination[since_id]"] == [ids[1]]
    assert rows(tmp_path, "select id from raw_rivo.widget_events order by id") == [
        (key,) for key in ids
    ]


def test_metrics_are_windowed_by_period_start(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    metric = record(
        "metric",
        445989430,
        id=[53859319979, 445989430],
        metric_type="participation_rate",
        score="0.21",
        time_threshold="day",
        started_at="2026-11-18T07:00:00Z",
    )
    _ = FakeRivo({"analytics/metrics": [metric]}).install(throttled_adapter)

    _ = load(RIVO, write_settings(tmp_path), (START, END), ["metrics"])

    assert rows(
        tmp_path, "select id, metric_type, score, started_at from raw_rivo.metrics"
    ) == [(445989430, "participation_rate", "0.21", START)]


def test_a_missing_api_key_fails_before_any_request(tmp_path: Path) -> None:
    env = write_settings(tmp_path, {"rivo": {}})

    with pytest.raises(ValueError, match="rivo.json"):
        _ = load(RIVO, env, (START, END))


def test_activity_is_daily_partitions_and_the_rest_snapshots(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = write_settings(tmp_path)
    body = "sources:\n  rivo: {history_start: 2026-10-06}\n"
    loaded = build_definitions(client(monkeypatch, tmp_path, body), env)
    graph = loaded.resolve_asset_graph()

    def key(table: str) -> dg.AssetKey:
        return dg.AssetKey(["raw", "rivo", table])

    assert {k.path[-1] for k in graph.get_all_asset_keys()} == {
        table.name for table in RIVO.tables
    }
    for table in RIVO.tables:
        assert graph.get(key(table.name)).is_partitioned == table.windowed
    assert {t.name for t in RIVO.tables if t.windowed} == {
        "points_events",
        "widget_events",
        "metrics",
    }
    job = loaded.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/dataset"] == "raw_rivo"
    assert job.tags.get("analytics/startable") == "true"
