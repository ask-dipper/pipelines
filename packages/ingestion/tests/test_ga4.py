"""GA4 reads one window of report days, their evidence and the catalog,
against an offline fake of the Data API behind dlt's own HTTP session."""

import json
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import cast
from urllib.parse import urlsplit

import dagster as dg
import pytest
from google.oauth2.credentials import Credentials
from requests import PreparedRequest

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.ga4 import source
from analytics_ingestion.ga4.model import DATE, REPORTS, Report
from analytics_ingestion.ga4.source import LATE_DAYS, TABLES, windowed
from analytics_ingestion.kit.partitioned_schedules import RANGE_END, RANGE_START
from analytics_ingestion.kit.windowed import Metadata, load
from tests.client_files import attach_only, client
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import raw_rows
from tests.source_environment import PROPERTY, write_settings

build_definitions = for_source("ga4")

HOST = "analyticsdata.googleapis.com"
START = datetime(2026, 11, 1, tzinfo=UTC)
END = datetime(2026, 11, 4, tzinfo=UTC)
DAYS = ["2026-11-01", "2026-11-02", "2026-11-03"]
DATABASE = "state/ga4/local/ga4.duckdb"
ACCESS_TOKEN = "fixture-access-token"
Values = tuple[list[str], list[str]]


def report_named(table: str) -> Report:
    return next(report for report in REPORTS if report.table == table)


def default_values(report: Report) -> list[Values]:
    return [
        (
            ["x"] * len(report.dimensions),
            ["1" if m.data_type == "bigint" else "2.5" for m in report.metrics],
        )
    ]


def body_of(request: PreparedRequest) -> dict[str, object]:
    raw = cast(bytes, request.body or b"{}")
    return cast(dict[str, object], json.loads(raw))


def day_of(body: Mapping[str, object]) -> str:
    return cast(list[dict[str, str]], body["dateRanges"])[0]["startDate"]


@dataclass
class Ga4:
    """Answers runReport and getMetadata like the Data API, from per-report,
    per-day rows; ``statuses`` answer the first requests, then 200."""

    rows: dict[tuple[str, str], list[Values]] = field(default_factory=dict)
    flags: dict[tuple[str, str], dict[str, object]] = field(default_factory=dict)
    statuses: list[int] = field(default_factory=list)
    requests: list[PreparedRequest] = field(default_factory=list)
    timeouts: list[object] = field(default_factory=list)
    last: int = 200

    def install(self, adapter: ThrottledAdapter) -> "Ga4":
        self.timeouts = adapter(HOST, self.answer, self.status)
        return self

    def status(self, request: PreparedRequest) -> int:
        self.requests.append(request)
        self.last = self.statuses.pop(0) if self.statuses else 200
        return self.last

    def answer(self, request: PreparedRequest) -> str:
        path = urlsplit(request.url or "").path
        if path.endswith("/metadata"):
            return json.dumps(METADATA)
        if not path.endswith(":runReport"):
            return json.dumps({"error": {"message": "Not found"}})
        if self.last != 200:
            return json.dumps({"error": {"message": "Quota exhausted"}})
        body = body_of(request)
        day = day_of(body)
        names = [d["name"] for d in cast(list[dict[str, str]], body["dimensions"])]
        report = next(
            r for r in REPORTS if [DATE.api, *(d.api for d in r.dimensions)] == names
        )
        rows = self.rows.get((report.table, day), default_values(report))
        offset = cast(int, body.get("offset", 0))
        page = rows[offset : offset + cast(int, body["limit"])]
        compact = day.replace("-", "")
        meta = {"timeZone": "America/New_York", "currencyCode": "USD"}
        response: dict[str, object] = {
            "dimensionHeaders": [{"name": name} for name in names],
            "metricHeaders": [{"name": m.api} for m in report.metrics],
            "metadata": meta | self.flags.get((report.table, day), {}),
        }
        if rows:
            response["rowCount"] = len(rows)
            response["rows"] = [
                {
                    "dimensionValues": [{"value": v} for v in [compact, *dims]],
                    "metricValues": [{"value": v} for v in metrics],
                }
                for dims, metrics in page
            ]
        return json.dumps(response)

    def reads(self) -> list[dict[str, object]]:
        """The report reads, leaving out the one-row evidence reads."""
        return [
            body
            for r in self.requests
            if (body := body_of(r)) and body.get("limit") != 1
        ]

    def days(self) -> list[str]:
        return sorted({day_of(body) for body in self.reads()})


METADATA = {
    "dimensions": [
        {"apiName": "date", "uiName": "Date", "category": "Time"},
        {"apiName": "customEvent:plan", "uiName": "Plan", "customDefinition": True},
    ],
    "metrics": [
        {
            "apiName": "purchaseRevenue",
            "type": "TYPE_CURRENCY",
            "deprecatedApiNames": ["totalRevenue"],
        }
    ],
}


def fake_credentials(*_: object) -> Credentials:
    return Credentials(token=ACCESS_TOKEN)


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> dict[str, str]:
    monkeypatch.setattr(source, "service_account_credentials", fake_credentials)
    return write_settings(tmp_path)


def read(
    env: dict[str, str],
    window: tuple[datetime, datetime] = (START, END),
    tables: Collection[str] | None = None,
    time_zone: str = "UTC",
) -> Metadata:
    return load(windowed(time_zone), env, window, tables)


def query(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(root / DATABASE, sql)


def test_a_window_reads_every_report_day_its_evidence_and_the_catalog(
    tmp_path: Path, env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    ga4 = Ga4().install(throttled_adapter)

    report = read(env)

    assert ga4.days() == DAYS
    for item in REPORTS:
        assert report[f"{item.table}_rows"] == len(DAYS)
    assert report["report_evidence_rows"] == len(REPORTS) * len(DAYS)
    assert {r.headers["Authorization"] for r in ga4.requests} == {
        f"Bearer {ACCESS_TOKEN}"
    }
    assert {urlsplit(r.url or "").path for r in ga4.requests} == {
        f"/v1beta/properties/{PROPERTY}:runReport",
        f"/v1beta/properties/{PROPERTY}/metadata",
    }
    assert query(
        tmp_path,
        "select session_source, sessions, purchase_revenue, key_events "
        "from raw_ga4.traffic_acquisition where date = '2026-11-01'",
    ) == [("x", 1, pytest.approx(2.5), pytest.approx(2.5))]
    assert query(
        tmp_path,
        "select count(*), min(time_zone), min(currency_code), min(property_id), "
        "min(row_count) from raw_ga4.report_evidence",
    ) == [(len(REPORTS) * len(DAYS), "America/New_York", "USD", PROPERTY, 1)]
    assert query(
        tmp_path,
        "select api_name, custom_definition from raw_ga4.dimensions order by 1",
    ) == [("customEvent:plan", True), ("date", False)]
    assert query(tmp_path, "select deprecated_api_names from raw_ga4.metrics") == [
        ('["totalRevenue"]',)
    ]


def test_the_manifest_has_windowed_reports_and_evidence_and_a_snapshot_catalog() -> (
    None
):
    windows = {table.name: table.window_field for table in TABLES}
    assert windows == {
        **{report.table: "date" for report in REPORTS},
        "report_evidence": "date",
        "dimensions": None,
        "metrics": None,
    }
    assert next(t for t in TABLES if t.name == "events").primary_key == (
        "date",
        "event_name",
    )


def test_a_window_reads_the_days_it_touches_in_the_time_zone(
    env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    ga4 = Ga4().install(throttled_adapter)
    # 03:00 UTC on 14 November is still 13 November in New York.
    window = (
        datetime(2026, 11, 13, 5, tzinfo=UTC),
        datetime(2026, 11, 14, 3, tzinfo=UTC),
    )
    _ = read(env, window, ["events"], time_zone="America/New_York")
    assert ga4.days() == ["2026-11-13"]


def test_only_the_tables_asked_for_are_read(
    env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    ga4 = Ga4().install(throttled_adapter)
    report = read(env, tables=["dimensions"])
    assert [urlsplit(r.url or "").path for r in ga4.requests] == [
        f"/v1beta/properties/{PROPERTY}/metadata"
    ]
    assert report["dimensions_rows"] == 2


def test_rereading_a_day_replaces_its_rows(
    tmp_path: Path, env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    _ = Ga4().install(throttled_adapter)
    _ = read(env)
    ga4 = Ga4()
    # A day's dimension values can change on a reread, such as (not set)
    # resolving to a real source; the old row must not survive.
    ga4.rows[("traffic_acquisition", "2026-11-02")] = [
        (["google", "cpc", "brand", "Paid Search"], ["3"] * 3 + ["1"] * 6),
        (["(direct)", "(none)", "(not set)", "Direct"], ["2"] * 3 + ["1"] * 6),
    ]
    _ = ga4.install(throttled_adapter)

    _ = read(env)

    assert query(
        tmp_path,
        "select session_source, sessions from raw_ga4.traffic_acquisition "
        "where date = '2026-11-02' order by 1",
    ) == [("(direct)", 2), ("google", 3)]
    assert query(
        tmp_path, "select count(*), count(distinct date) from raw_ga4.events"
    ) == [(3, 3)]
    assert query(tmp_path, "select count(*) from raw_ga4.report_evidence") == [
        (len(REPORTS) * len(DAYS),)
    ]


def test_an_empty_reread_day_keeps_its_older_rows(
    tmp_path: Path, env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    _ = Ga4().install(throttled_adapter)
    _ = read(env)
    ga4 = Ga4()
    ga4.rows[("events", "2026-11-03")] = []
    _ = ga4.install(throttled_adapter)

    _ = read(env)

    assert query(
        tmp_path, "select count(*) from raw_ga4.events where date = '2026-11-03'"
    ) == [(1,)]
    assert query(
        tmp_path,
        "select row_count from raw_ga4.report_evidence "
        "where report = 'events' and date = '2026-11-03'",
    ) == [(0,)]


def test_reads_every_page_of_a_day(
    tmp_path: Path,
    env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    throttled_adapter: ThrottledAdapter,
) -> None:
    ga4 = Ga4()
    ga4.rows[("events", "2026-11-01")] = [([n], ["1", "1", "0"]) for n in "abcde"]
    _ = ga4.install(throttled_adapter)
    monkeypatch.setattr(source, "PAGE_SIZE", 2)

    _ = read(env, tables=["events"])

    offsets = [
        body.get("offset") for body in ga4.reads() if day_of(body) == "2026-11-01"
    ]
    assert offsets == [0, 2, 4]
    assert query(
        tmp_path,
        "select event_name from raw_ga4.events where date = '2026-11-01' order by 1",
    ) == [("a",), ("b",), ("c",), ("d",), ("e",)]


def test_evidence_records_what_ga4_withheld(
    tmp_path: Path, env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    ga4 = Ga4()
    ga4.flags[("landing_pages", "2026-11-02")] = {
        "subjectToThresholding": True,
        "dataLossFromOtherRow": True,
        "samplingMetadatas": [{"samplesReadCount": "10", "samplingSpaceSize": "99"}],
        "dataTruncationReasons": ["DATA_TRUNCATION_TYPE_PROPERTY"],
    }
    ga4.rows[("events", "2026-11-03")] = []
    _ = ga4.install(throttled_adapter)

    _ = read(env, tables=["report_evidence"])

    assert not ga4.reads()
    assert query(
        tmp_path,
        "select report, date::varchar, row_count, subject_to_thresholding, "
        "data_loss_from_other_row, sampled, truncation_reasons "
        "from raw_ga4.report_evidence "
        "where subject_to_thresholding or row_count = 0 order by report",
    ) == [
        ("events", "2026-11-03", 0, False, False, False, None),
        (
            "landing_pages",
            "2026-11-02",
            1,
            True,
            True,
            True,
            "DATA_TRUNCATION_TYPE_PROPERTY",
        ),
    ]


def test_a_non_integer_count_fails_the_load(
    env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    ga4 = Ga4()
    ga4.rows[("events", "2026-11-01")] = [(["a"], ["1.5", "1", "0"])]
    _ = ga4.install(throttled_adapter)
    with pytest.raises(Exception, match=r"events\.event_count is not an integer"):
        _ = read(env, tables=["events"])


def test_rate_limits_are_retried_and_other_errors_fail_with_googles_message(
    env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    ga4 = Ga4(statuses=[429]).install(throttled_adapter)
    report = read(env, tables=["events"])
    assert report["events_rows"] == len(DAYS)
    assert all(timeout is not None for timeout in ga4.timeouts)

    _ = Ga4(statuses=[403]).install(throttled_adapter)
    with pytest.raises(Exception, match="HTTP 403: Quota exhausted"):
        _ = read(env, tables=["events"])


@pytest.mark.parametrize(
    ("settings", "message"),
    [
        ({"service_account": {}}, "property_id"),
        ({"property_id": "G-7F1AE12JLR", "service_account": {}}, "numeric property"),
        ({"property_id": PROPERTY}, "service_account"),
    ],
)
def test_settings_are_checked_before_any_request(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    settings: dict[str, object],
    message: str,
) -> None:
    ga4 = Ga4().install(throttled_adapter)
    with pytest.raises(ValueError, match=message):
        _ = read(write_settings(tmp_path, {"ga4": settings}))
    assert not ga4.requests


def test_every_table_and_column_is_described(
    tmp_path: Path, env: dict[str, str], throttled_adapter: ThrottledAdapter
) -> None:
    _ = Ga4().install(throttled_adapter)
    _ = read(env)
    schema = attach_only(tmp_path / "state/ga4/local").default_schema
    tables = {str(table.get("name")): table for table in schema.data_tables()}
    assert set(tables) == {table.name for table in TABLES}
    for name, table in tables.items():
        assert str(table.get("description", "")).strip(), name
        for column, hints in table.get("columns", {}).items():
            if not column.startswith("_dlt"):
                assert str(hints.get("description", "")).strip(), f"{name}.{column}"


SCHEDULED = """
sources:
  ga4:
    history_start: "2026-01-01"
    schedule: {refresh: daily}
"""


def test_the_reference_consumer_has_one_asset_per_table_and_rereads_late_days(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    env: dict[str, str],
    throttled_adapter: ThrottledAdapter,
) -> None:
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    ga4 = Ga4().install(throttled_adapter)
    defs = build_definitions(client(monkeypatch, tmp_path, SCHEDULED), env)

    with dg.instance_for_test() as instance:
        result = defs.resolve_job_def("ga4_load").execute_in_process(
            instance=instance,
            tags={RANGE_START: "2026-11-01", RANGE_END: "2026-11-02"},
        )
        loaded = {
            event.asset_key: event.materialization.metadata["dagster/row_count"].value
            for event in result.get_asset_materialization_events()
        }
        [schedule] = list(defs.schedules or [])
        assert isinstance(schedule, dg.ScheduleDefinition)
        with dg.build_schedule_context(
            instance=instance,
            scheduled_execution_time=datetime(2026, 11, 20, 1, tzinfo=UTC),
        ) as context:
            data = schedule.evaluate_tick(context)

    keys = {dg.AssetKey(["raw", "ga4", table.name]) for table in TABLES}
    assert set(loaded) == keys
    assert loaded[dg.AssetKey(["raw", "ga4", "events"])] == 2
    assert ga4.days() == ["2026-11-01", "2026-11-02"]
    assert schedule.name == "ga4_refresh_schedule"
    [request] = data.run_requests or []
    today = date(2026, 11, 20)
    assert (request.tags[RANGE_START], request.tags[RANGE_END]) == (
        (today - timedelta(days=LATE_DAYS)).isoformat(),
        today.isoformat(),
    )


def test_an_unlisted_source_registers_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, env: dict[str, str]
) -> None:
    config = client(monkeypatch, tmp_path, "sources:\n  shopify_products:\n")
    assert build_definitions(config, env).assets is None
