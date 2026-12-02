"""Impact Radius reads one window of action dates and merges it on Id."""

import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import dagster as dg
import pytest
import requests

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.impact_radius.source import TABLES, windowed
from analytics_ingestion.kit.windowed import load
from tests.client_files import client
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import raw_rows
from tests.source_environment import SID, write_settings

build_definitions = for_source("impact_radius")

HOST = "api.impact.com"
START = datetime(2026, 11, 1, tzinfo=UTC)
END = datetime(2026, 11, 2, tzinfo=UTC)
DATABASE = "state/impact_radius/local/impact_radius.duckdb"


class FakeImpact:
    """Impact's v14 ``GET Actions``, served page by page through dlt's own
    session, so its retries and timeouts apply: ``pages`` to a filter on
    action dates, ``locked`` to one on locking dates."""

    def __init__(
        self,
        pages: list[list[dict[str, object]]],
        locked: list[list[dict[str, object]]] | None = None,
    ) -> None:
        self.pages = pages
        self.locked = locked or []
        self.asked: list[requests.PreparedRequest] = []

    def install(self, adapter: ThrottledAdapter) -> "FakeImpact":
        _ = adapter(HOST, self.answer)
        return self

    def answer(self, request: requests.PreparedRequest) -> str:
        self.asked.append(request)
        asked = query(request)
        page = int(asked["Page"][0])
        pages = self.locked if "LockingDateStart" in asked else self.pages
        return json.dumps(
            {
                "@page": str(page),
                "@numpages": str(len(pages)),
                "Actions": pages[page - 1] if pages else [],
            }
        )


def query(request: requests.PreparedRequest) -> dict[str, list[str]]:
    return parse_qs(urlsplit(request.url or "").query)


def action(action_id: str, state: str = "PENDING") -> dict[str, object]:
    return {
        "Id": action_id,
        "CampaignId": "1234",
        "EventDate": "2026-11-01T08:00:00-07:00",
        "State": state,
        "Amount": "120.00",
        "Payout": "12.00",
        "CustomerEmail": "buyer@example.com",
        "IpAddress": "192.0.2.1",
    }


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(root / DATABASE, sql)


def test_a_window_reads_every_page_of_its_action_dates(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    impact = FakeImpact([[action("1"), action("2")], [action("3")]])
    _ = impact.install(throttled_adapter)

    report = load(windowed(), write_settings(tmp_path), (START, END))

    assert report["actions_rows"] == 3
    # Two pages by action date, then the one empty page by locking date.
    assert [query(request)["Page"] for request in impact.asked] == [
        ["1"],
        ["2"],
        ["1"],
    ]
    first = impact.asked[0]
    assert urlsplit(first.url or "").path == f"/Advertisers/{SID}/Actions"
    assert query(first) | {"Page": []} == {
        "ActionDateStart": ["2026-11-01T00:00:00+00:00"],
        "ActionDateEnd": ["2026-11-02T00:00:00+00:00"],
        "CampaignId": ["1234"],
        "PageSize": ["20000"],
        "Page": [],
    }
    assert query(impact.asked[2]) | {"Page": []} == {
        "LockingDateStart": ["2026-11-01T00:00:00+00:00"],
        "LockingDateEnd": ["2026-11-02T00:00:00+00:00"],
        "CampaignId": ["1234"],
        "PageSize": ["20000"],
        "Page": [],
    }
    assert first.headers["IR-Version"] == "14"
    assert str(first.headers["Authorization"]).startswith("Basic ")
    assert rows(tmp_path, "select id from raw_impact_radius.actions order by id") == [
        ("1",),
        ("2",),
        ("3",),
    ]


def test_window_bounds_drop_fractional_seconds(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    """Impact rejects fractional seconds; a refresh ends at the run's start."""
    impact = FakeImpact([]).install(throttled_adapter)
    end = datetime(2026, 11, 2, 12, 30, 5, 123456, tzinfo=UTC)

    _ = load(windowed(), write_settings(tmp_path), (START, end))

    assert query(impact.asked[0])["ActionDateEnd"] == ["2026-11-02T12:30:05+00:00"]


def test_requests_retry_rate_limits_with_a_timeout(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    timeouts = throttled_adapter(
        HOST, json.dumps({"@numpages": "1", "Actions": [action("1")]}), [429, 200]
    )

    _ = load(windowed(), write_settings(tmp_path), (START, END))

    assert rows(tmp_path, "select id from raw_impact_radius.actions") == [("1",)]
    # A retried request, then the read by locking date.
    assert len(timeouts) == 3
    assert all(timeout is not None for timeout in timeouts)


def test_an_action_read_again_keeps_one_row_at_its_latest_state(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    impact = FakeImpact([[action("1"), action("2")]]).install(throttled_adapter)
    env = write_settings(tmp_path)
    _ = load(windowed(), env, (START, END))

    impact.pages = [[action("2", "APPROVED")]]
    _ = load(windowed(), env, (START, END))

    assert rows(
        tmp_path, "select id, state from raw_impact_radius.actions order by id"
    ) == [("1", "PENDING"), ("2", "APPROVED")]


def test_only_approved_fields_are_kept(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    _ = FakeImpact([[action("1")]]).install(throttled_adapter)

    _ = load(windowed(), write_settings(tmp_path), (START, END))

    columns = {
        name
        for (name,) in rows(
            tmp_path,
            "select column_name from information_schema.columns "
            "where table_schema = 'raw_impact_radius' and table_name = 'actions'",
        )
    }
    assert {"id", "campaign_id", "event_date", "state", "amount"} <= columns
    assert not {"customer_email", "ip_address"} & columns


def test_an_empty_window_loads_nothing(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    impact = FakeImpact([]).install(throttled_adapter)

    report = load(windowed(), write_settings(tmp_path), (START, END))

    assert report["actions_rows"] == 0
    assert len(impact.asked) == 2


def test_an_action_locked_in_the_window_lands_at_its_final_state(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    """Impact reverses rather than deletes; an action locks at its final state."""
    impact = FakeImpact([[action("1")]]).install(throttled_adapter)
    env = write_settings(tmp_path)
    _ = load(windowed(), env, (START, END))

    # A month on, the window holds the day action 1 locked, reversed.
    impact.pages, impact.locked = [[action("2")]], [[action("1", "REVERSED")]]
    _ = load(windowed(), env, (START, END))

    assert rows(
        tmp_path, "select id, state from raw_impact_radius.actions order by id"
    ) == [("1", "REVERSED"), ("2", "PENDING")]


@pytest.mark.parametrize(
    "settings",
    [
        {"auth_token": "token", "campaign_id": "1234"},
        {"account_sid": SID, "campaign_id": "1234"},
        {"account_sid": SID, "auth_token": "token"},
        {"account_sid": SID, "auth_token": "token", "campaign_id": "12a"},
    ],
)
def test_settings_are_checked_before_any_request(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, settings: dict[str, object]
) -> None:
    impact = FakeImpact([[action("1")]]).install(throttled_adapter)
    env = write_settings(tmp_path, {"impact_radius": settings})

    with pytest.raises(ValueError, match="impact_radius.json"):
        _ = load(windowed(), env, (START, END))
    assert not impact.asked


def test_the_manifest_declares_one_windowed_table_by_action_date() -> None:
    [table] = TABLES
    assert (table.name, table.primary_key, table.window_field) == (
        "actions",
        ("id",),
        "event_date",
    )


Definitions = Callable[[str], dg.Definitions]


@pytest.fixture
def definitions(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Definitions:
    def built(options: str) -> dg.Definitions:
        body = f"sources:\n  impact_radius: {options}\n"
        return build_definitions(
            client(monkeypatch, tmp_path, body), write_settings(tmp_path)
        )

    return built


def test_one_asset_per_table_in_one_startable_job(definitions: Definitions) -> None:
    loaded = definitions("{history_start: 2026-01-01}")

    job = loaded.resolve_job_def("impact_radius_load")
    assert job.tags["analytics/exclusive-resource"] == "impact-radius"
    assert job.tags["analytics/dataset"] == "raw_impact_radius"
    assert {
        key.to_user_string()
        for asset in loaded.assets or []
        if isinstance(asset, dg.AssetsDefinition)
        for key in asset.keys
    } == {"raw/impact_radius/actions"}
    assert loaded.schedules is None


def test_a_schedule_block_adds_a_stopped_refresh(definitions: Definitions) -> None:
    loaded = definitions("{history_start: 2026-01-01, schedule: {refresh: hourly}}")

    schedule = loaded.resolve_schedule_def("impact_radius_refresh_schedule")
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
