"""GA4 daily reports against an offline Data API fake and local DuckDB."""

import json
import threading
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import cast
from unittest.mock import ANY

import dagster as dg
import dlt
import duckdb
import pytest
import requests
from dlt.pipeline.pipeline import Pipeline
from urllib3.util.retry import Retry

from analytics_ingestion.client import client_config
from analytics_ingestion.defs.ga4 import build_definitions
from analytics_ingestion.ga4.client import HttpApi, retrying
from analytics_ingestion.ga4.model import DATE, REPORTS, Report
from analytics_ingestion.ga4.source import load_ga4, window
from tests.client_files import listing, write_client

PROPERTY = "123456"
# 03:00 UTC on 14 November is still 13 November in New York, so yesterday in
# the property's time zone is 12 November.
NOW = datetime(2026, 11, 14, 3, 0, tzinfo=UTC)
YESTERDAY = date(2026, 11, 12)
Values = tuple[list[str], list[str]]
SLEEPS: list[int] = []


def report_named(table: str) -> Report:
    return next(report for report in REPORTS if report.table == table)


def default_values(report: Report) -> list[Values]:
    return [
        (
            ["x"] * len(report.dimensions),
            ["1" if m.data_type == "bigint" else "2.5" for m in report.metrics],
        )
    ]


class Ga4:
    """Answers runReport like the Data API, from per-report, per-day rows."""

    def __init__(self, zone: str = "America/New_York") -> None:
        self.zone = zone
        self.rows: dict[tuple[str, str], list[Values]] = {}
        self.metadata_flags: dict[tuple[str, str], dict[str, object]] = {}
        self.bodies: list[Mapping[str, object]] = []
        self.fail_day: str | None = None

    def run_report(self, body: Mapping[str, object]) -> dict[str, object]:
        self.bodies.append(body)
        ranges = cast(list[dict[str, str]], body["dateRanges"])
        day = ranges[0]["startDate"]
        meta: dict[str, object] = {"timeZone": self.zone, "currencyCode": "USD"}
        if day == "yesterday":
            return {"metadata": meta, "kind": "analyticsData#runReport"}
        if day == self.fail_day:
            raise ValueError("GA4 runReport failed: HTTP 503: unavailable")
        names = [d["name"] for d in cast(list[dict[str, str]], body["dimensions"])]
        report = next(
            r for r in REPORTS if [DATE.api, *(d.api for d in r.dimensions)] == names
        )
        rows = self.rows.get((report.table, day), default_values(report))
        offset = cast(int, body["offset"])
        page = rows[offset : offset + cast(int, body["limit"])]
        compact = day.replace("-", "")
        response: dict[str, object] = {
            "dimensionHeaders": [{"name": name} for name in names],
            "metricHeaders": [
                {"name": m.api, "type": "TYPE_INTEGER"} for m in report.metrics
            ],
            "metadata": meta | self.metadata_flags.get((report.table, day), {}),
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
        return response

    def metadata(self) -> dict[str, object]:
        return {
            "dimensions": [
                {"apiName": "date", "uiName": "Date", "category": "Time"},
                {
                    "apiName": "customEvent:plan",
                    "uiName": "Plan",
                    "customDefinition": True,
                },
            ],
            "metrics": [
                {
                    "apiName": "purchaseRevenue",
                    "type": "TYPE_CURRENCY",
                    "deprecatedApiNames": ["totalRevenue"],
                }
            ],
        }

    def days(self) -> list[str]:
        return sorted(
            {
                cast(list[dict[str, str]], body["dateRanges"])[0]["startDate"]
                for body in self.bodies
            }
            - {"yesterday"}
        )


def environment(
    root: Path,
    monkeypatch: pytest.MonkeyPatch,
    history_start: str = "2026-11-01",
    settings: dict[str, object] | None = None,
) -> dict[str, str]:
    folder = root / "secrets"
    folder.mkdir(exist_ok=True)
    (folder / "ga4.json").write_text(
        json.dumps(
            settings
            if settings is not None
            else {"property_id": PROPERTY, "service_account": {"type": "x"}}
        )
    )
    config = write_client(
        monkeypatch, root, f"sources:\n  ga4:\n    history_start: {history_start}\n"
    )
    return {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_CLIENT_CONFIG": str(config),
        "ANALYTICS_SOURCE_SECRETS_ROOT": str(folder),
        "ANALYTICS_INGESTION_STATE_ROOT": str(root / "state"),
    }


def query(root: Path, sql: str) -> list[tuple[object, ...]]:
    raw = root / "state/ga4/local/ga4.duckdb"
    with duckdb.connect(str(raw), read_only=True) as connection:
        return connection.execute(sql).fetchall()


def attached(root: Path) -> Pipeline:
    return dlt.attach(
        f"ga4_local_{PROPERTY}", pipelines_dir=str(root / "state/ga4/local")
    )


def iso(start: date, end: date) -> list[str]:
    return [
        (start + timedelta(days=n)).isoformat() for n in range((end - start).days + 1)
    ]


def test_window_rereads_recent_days_and_bounds_catch_up() -> None:
    start = date(2026, 1, 1)
    assert window(start, None, date(2026, 1, 3)) == [
        date(2026, 1, 1),
        date(2026, 1, 2),
        date(2026, 1, 3),
    ]
    first = window(start, None, date(2026, 11, 12))
    assert (first[0], first[-1], len(first)) == (start, date(2026, 3, 31), 90)
    again = window(start, date(2026, 3, 31), date(2026, 11, 12))
    assert again[0] == date(2026, 3, 18)
    assert window(start, date(2026, 11, 12), date(2026, 11, 12))[0] == date(
        2026, 10, 30
    )
    assert window(date(2026, 12, 1), None, date(2026, 11, 12)) == []


def test_first_run_loads_every_report_from_history_start_to_yesterday(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ga4 = Ga4()

    report = load_ga4(environment(tmp_path, monkeypatch), api=ga4, now=NOW)

    days = iso(date(2026, 11, 1), YESTERDAY)
    assert ga4.days() == days
    assert (report["window_start"], report["window_end"]) == (days[0], days[-1])
    assert report["row_count"] == len(REPORTS) * len(days)
    for item in REPORTS:
        assert query(tmp_path, f"select count(*) from raw_ga4.{item.table}") == [
            (len(days),)
        ]
    assert query(
        tmp_path,
        "select session_source, sessions, purchase_revenue, key_events "
        "from raw_ga4.traffic_acquisition where date = '2026-11-01'",
    ) == [("x", 1, pytest.approx(2.5), pytest.approx(2.5))]
    assert query(
        tmp_path,
        "select count(*), count(distinct run_id), min(time_zone), "
        "min(currency_code), min(property_id) from raw_ga4.report_evidence",
    ) == [(len(REPORTS) * len(days), 1, "America/New_York", "USD", PROPERTY)]
    assert query(
        tmp_path,
        "select api_name, custom_definition from raw_ga4.dimensions order by 1",
    ) == [("customEvent:plan", True), ("date", False)]
    assert query(tmp_path, "select deprecated_api_names from raw_ga4.metrics") == [
        ('["totalRevenue"]',)
    ]


def test_rerun_replaces_reread_days_without_duplicates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(tmp_path, monkeypatch)
    _ = load_ga4(env, api=Ga4(), now=NOW)
    ga4 = Ga4()
    # A day's dimension values can change on a reread, such as (not set)
    # resolving to a real source; the old row must not survive.
    ga4.rows[("traffic_acquisition", "2026-11-05")] = [
        (["google", "cpc", "brand", "Paid Search"], ["3"] * 3 + ["1"] * 6),
        (["(direct)", "(none)", "(not set)", "Direct"], ["2"] * 3 + ["1"] * 6),
    ]

    _ = load_ga4(env, api=ga4, now=NOW + timedelta(days=1))

    assert ga4.days() == iso(date(2026, 11, 1), date(2026, 11, 13))
    assert query(
        tmp_path,
        "select session_source, sessions from raw_ga4.traffic_acquisition "
        "where date = '2026-11-05' order by 1",
    ) == [("(direct)", 2), ("google", 3)]
    assert query(
        tmp_path,
        "select count(*), count(distinct date) from raw_ga4.events",
    ) == [(13, 13)]


def test_rereads_only_the_last_fourteen_days(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(tmp_path, monkeypatch, history_start="2026-10-01")
    _ = load_ga4(env, api=Ga4(), now=NOW)
    ga4 = Ga4()

    _ = load_ga4(env, api=ga4, now=NOW + timedelta(days=1))

    assert ga4.days() == iso(date(2026, 10, 30), date(2026, 11, 13))


def test_long_history_catches_up_in_bounded_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(tmp_path, monkeypatch, history_start="2026-01-01")
    first = Ga4()
    report = load_ga4(env, api=first, now=NOW)
    assert first.days() == iso(date(2026, 1, 1), date(2026, 3, 31))
    assert report["load_ids"] == [ANY] * 13

    second = Ga4()
    _ = load_ga4(env, api=second, now=NOW)
    assert second.days() == iso(date(2026, 3, 18), date(2026, 6, 15))


def test_moving_history_start_reloads_from_the_new_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = load_ga4(environment(tmp_path, monkeypatch), api=Ga4(), now=NOW)
    ga4 = Ga4()
    env = environment(tmp_path, monkeypatch, history_start="2026-10-01")

    _ = load_ga4(env, api=ga4, now=NOW)

    assert ga4.days() == iso(date(2026, 10, 1), YESTERDAY)


def test_reads_every_page_of_a_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ga4 = Ga4()
    ga4.rows[("events", "2026-11-01")] = [
        ([name], ["1", "1", "0"]) for name in ("a", "b", "c", "d", "e")
    ]

    _ = load_ga4(environment(tmp_path, monkeypatch), api=ga4, now=NOW, page_size=2)

    offsets = [
        body["offset"]
        for body in ga4.bodies
        if cast(list[dict[str, str]], body["dateRanges"])[0]["startDate"]
        == "2026-11-01"
        and body["dimensions"] == [{"name": "date"}, {"name": "eventName"}]
    ]
    assert offsets == [0, 2, 4]
    assert query(
        tmp_path,
        "select event_name from raw_ga4.events where date = '2026-11-01' order by 1",
    ) == [("a",), ("b",), ("c",), ("d",), ("e",)]


def test_evidence_records_gaps_ga4_reports(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ga4 = Ga4()
    ga4.metadata_flags[("landing_pages", "2026-11-02")] = {
        "subjectToThresholding": True,
        "dataLossFromOtherRow": True,
        "samplingMetadatas": [{"samplesReadCount": "10", "samplingSpaceSize": "99"}],
        "dataTruncationReasons": ["DATA_TRUNCATION_TYPE_PROPERTY"],
    }
    ga4.rows[("events", "2026-11-03")] = []

    _ = load_ga4(environment(tmp_path, monkeypatch), api=ga4, now=NOW)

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


def test_an_empty_reread_day_keeps_its_older_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(tmp_path, monkeypatch)
    _ = load_ga4(env, api=Ga4(), now=NOW)
    ga4 = Ga4()
    ga4.rows[("events", "2026-11-03")] = []

    _ = load_ga4(env, api=ga4, now=NOW)

    assert query(
        tmp_path, "select count(*) from raw_ga4.events where date = '2026-11-03'"
    ) == [(1,)]


def test_a_failed_read_keeps_earlier_batches_and_retries_the_rest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(tmp_path, monkeypatch, history_start="2026-10-01")
    ga4 = Ga4()
    ga4.fail_day = "2026-10-20"

    with pytest.raises(ValueError, match="HTTP 503"):
        _ = load_ga4(env, api=ga4, now=NOW)

    # Batches of seven days: 1-7 and 8-14 committed; 15-21 failed.
    assert query(tmp_path, "select max(date)::varchar from raw_ga4.events") == [
        ("2026-10-14",)
    ]
    retry = Ga4()
    _ = load_ga4(env, api=retry, now=NOW)
    assert retry.days()[0] == "2026-10-01"
    assert query(
        tmp_path, "select count(*), count(distinct date) from raw_ga4.events"
    ) == [(43, 43)]


def test_a_failed_load_is_finished_before_reading_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(tmp_path, monkeypatch)
    real_load = Pipeline.load
    calls: list[int] = []

    def failing_load(self: Pipeline, *args: object, **kwargs: object) -> object:
        calls.append(1)
        if len(calls) == 2:
            raise RuntimeError("warehouse unavailable")
        return real_load(self, *args, **kwargs)  # pyright: ignore[reportArgumentType]

    monkeypatch.setattr(Pipeline, "load", failing_load)
    with pytest.raises(Exception, match="warehouse unavailable"):
        _ = load_ga4(env, api=Ga4(), now=NOW)
    assert attached(tmp_path).has_pending_data

    _ = load_ga4(env, api=Ga4(), now=NOW)

    assert not attached(tmp_path).has_pending_data
    assert query(
        tmp_path, "select count(*), count(distinct date) from raw_ga4.events"
    ) == [(12, 12)]


def test_a_non_integer_count_fails_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ga4 = Ga4()
    ga4.rows[("events", "2026-11-01")] = [(["a"], ["1.5", "1", "0"])]
    with pytest.raises(ValueError, match=r"events\.event_count is not an integer"):
        _ = load_ga4(environment(tmp_path, monkeypatch), api=ga4, now=NOW)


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
    monkeypatch: pytest.MonkeyPatch,
    settings: dict[str, object],
    message: str,
) -> None:
    ga4 = Ga4()
    with pytest.raises(ValueError, match=message):
        _ = load_ga4(
            environment(tmp_path, monkeypatch, settings=settings), api=ga4, now=NOW
        )
    assert not ga4.bodies


def test_every_loaded_table_and_column_is_described(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = load_ga4(environment(tmp_path, monkeypatch), api=Ga4(), now=NOW)
    schema = attached(tmp_path).default_schema
    problems: list[str] = []
    tables = {str(table.get("name")): table for table in schema.data_tables()}
    for name, table in tables.items():
        if not str(table.get("description", "")).strip():
            problems.append(name)
        problems.extend(
            f"{name}.{column}"
            for column, hints in table.get("columns", {}).items()
            if not column.startswith("_dlt")
            and not str(hints.get("description", "")).strip()
        )
    assert problems == []
    assert {item.table for item in REPORTS} < set(tables)


class _Handler(BaseHTTPRequestHandler):
    statuses: list[int] = []
    seen: list[tuple[str, str, object]] = []

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body: object = json.loads(self.rfile.read(length))  # pyright: ignore[reportAny]
        self.seen.append(("POST", self.path, body))
        self._answer()

    def do_GET(self) -> None:
        self.seen.append(("GET", self.path, None))
        self._answer()

    def _answer(self) -> None:
        status = self.statuses.pop(0)
        payload: dict[str, object] = (
            {"rows": []}
            if status == 200
            else {"error": {"code": status, "message": f"problem {status}"}}
        )
        data = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Retry-After", "0")
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        _ = self.wfile.write(data)

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        pass


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """A local Data API stand-in; retry waits are recorded, not slept."""

    def record(_: Retry, response: object = None) -> None:
        SLEEPS.append(1)

    monkeypatch.setattr(Retry, "sleep", record)
    SLEEPS.clear()
    _Handler.statuses = []
    _Handler.seen = []
    httpd = HTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{httpd.server_port}/v1beta"
    httpd.shutdown()


def test_http_api_retries_rate_limits_then_reads(server: str) -> None:
    _Handler.statuses = [429, 503, 200, 200]
    api = HttpApi(retrying(requests.Session()), PROPERTY, server)

    assert api.run_report({"limit": 1}) == {"rows": []}
    assert api.metadata() == {"rows": []}
    assert [(method, path) for method, path, _ in _Handler.seen] == [
        ("POST", f"/v1beta/properties/{PROPERTY}:runReport"),
    ] * 3 + [("GET", f"/v1beta/properties/{PROPERTY}/metadata")]
    assert _Handler.seen[0][2] == {"limit": 1}


def test_http_api_fails_with_googles_message(server: str) -> None:
    _Handler.statuses = [400]
    api = HttpApi(retrying(requests.Session()), PROPERTY, server)
    with pytest.raises(ValueError, match="HTTP 400: problem 400"):
        _ = api.run_report({})


def test_http_api_stops_after_bounded_retries(server: str) -> None:
    _Handler.statuses = [429] * 5
    api = HttpApi(retrying(requests.Session()), PROPERTY, server)
    with pytest.raises(ValueError, match="HTTP 429"):
        _ = api.run_report({})
    assert len(_Handler.seen) == 5
    assert len(SLEEPS) == 4


def test_job_is_serialized_and_scheduled_only_with_a_schedule_block(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(tmp_path, monkeypatch)
    manual = build_definitions(client_config(), env)
    job = manual.resolve_job_def("ga4_reports_load")
    assert job.tags["analytics/exclusive-resource"] == "ga4"
    assert job.tags["dagster/max_runtime"] == "1800"
    assert manual.schedules is None

    body = (
        "sources:\n  ga4:\n    history_start: 2026-11-01\n"
        "    schedule: {refresh: daily}\n"
    )
    _ = write_client(monkeypatch, tmp_path, body, zone="America/Denver")
    (timer,) = build_definitions(client_config(), env).schedules or []
    assert isinstance(timer, dg.ScheduleDefinition)
    assert timer.name == "ga4_reports_refresh_schedule"
    assert timer.job_name == "ga4_reports_load"
    assert timer.cron_schedule == "12 6 * * *"
    assert timer.execution_timezone == "America/Denver"
    assert timer.default_status == dg.DefaultScheduleStatus.STOPPED

    unlisted = listing(monkeypatch, tmp_path, "impact_radius")
    assert not build_definitions(unlisted, env).jobs
