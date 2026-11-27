"""Northbeam exports one window of days, waits for the export, reads its CSV
files and replaces every row of each day it read."""

import csv
import io
import json
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Protocol, cast
from urllib.parse import urlsplit

import dagster as dg
import pytest
import requests
from requests.adapters import HTTPAdapter

from analytics_ingestion.defs.northbeam import JOB_NAME, build_definitions
from analytics_ingestion.kit.partitioned_schedules import RANGE_END, RANGE_START
from analytics_ingestion.kit.windowed import load
from analytics_ingestion.northbeam import source as northbeam
from analytics_ingestion.northbeam.source import CSV_FIELDS, windowed
from tests.client_files import client
from tests.duckdb_reads import raw_rows
from tests.source_environment import NORTHBEAM_CLIENT, NORTHBEAM_KEY, write_settings

API = "api.northbeam.io"
FILES = "storage.googleapis.com"
ZONE = "America/Los_Angeles"
# 2026-11-01 and 2026-11-02 in Los Angeles.
START = datetime(2026, 11, 1, 7, tzinfo=UTC)
END = datetime(2026, 11, 3, 8, tzinfo=UTC)
DATABASE = "state/northbeam/local/northbeam.duckdb"
MODELS = [
    {"id": "last_touch", "name": "Last touch"},
    {"id": "northbeam_custom__va", "name": "Clicks + Modeled Views"},
]
Row = dict[str, str]


def sale(day: str, ad_id: str = "a1", **values: str) -> Row:
    row = dict.fromkeys(CSV_FIELDS, "")
    return (
        row
        | {
            "date": day,
            "campaign_name": "Holiday",
            "campaign_id": "c1",
            "adset_name": "Prospecting",
            "adset_id": "s1",
            "ad_name": "Video",
            "ad_id": ad_id,
            "kind": "",
            "platform": "fb",
            "status": "Active",
            "accounting_mode": "Accrual performance",
            "attribution_model": "Last touch",
            "attribution_window": "1",
            "spend": "2004.4100000000003",
            "transactions": "1.5",
            "revenue": "",
        }
        | values
    )


@dataclass
class FakeNorthbeam:
    """Northbeam's export API and the storage its files are served from.
    Each export finishes after ``pending`` polls with ``status`` and links
    to one file per entry of ``files``."""

    files: list[list[Row]]
    status: str = "SUCCESS"
    pending: int = 1
    # An answer Northbeam refuses an export with, such as a 422.
    refused: tuple[int, str] | None = None
    header: list[str] = field(default_factory=lambda: list(CSV_FIELDS))
    asked: list[requests.PreparedRequest] = field(
        default_factory=list[requests.PreparedRequest]
    )

    def install(self, monkeypatch: pytest.MonkeyPatch) -> "FakeNorthbeam":
        def send(
            _: HTTPAdapter, request: requests.PreparedRequest, **__: object
        ) -> requests.Response:
            self.asked.append(request)
            response = requests.Response()
            response.status_code = 200
            if self.refused and (request.url or "").endswith("/data-export"):
                response.status_code = self.refused[0]
            response.request = request
            response.url = request.url or ""
            response.raw = io.BytesIO(self.answer(request).encode())
            return response

        monkeypatch.setattr(HTTPAdapter, "send", send)
        return self

    def answer(self, request: requests.PreparedRequest) -> str:
        url = urlsplit(request.url or "")
        if url.hostname == FILES:
            return self.csv(int(url.path.rsplit("-", 1)[1].removesuffix(".csv")))
        assert url.hostname == API
        path = url.path.removeprefix("/v1/exports/")
        if path == "attribution-models":
            return json.dumps({"attribution_models": MODELS})
        if path == "data-export" and self.refused:
            return self.refused[1]
        if path == "data-export":
            return json.dumps({"id": "export-1"})
        assert path == "data-export/result/export-1"
        if self.pending > 0:
            self.pending -= 1
            return json.dumps({"status": "PENDING", "result": []})
        links = [
            f"https://{FILES}/private/sales-{n}.csv?X-Goog-Signature=secret"
            for n in range(len(self.files))
        ]
        return json.dumps({"status": self.status, "result": links})

    def csv(self, n: int) -> str:
        out = io.StringIO()
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(self.header)
        for row in self.files[n]:
            writer.writerow([row[name] for name in self.header])
        return out.getvalue()

    def to(self, host: str) -> list[requests.PreparedRequest]:
        return [r for r in self.asked if urlsplit(r.url or "").hostname == host]

    def body(self) -> dict[str, object]:
        [found] = self.bodies()
        return found

    def bodies(self) -> list[dict[str, object]]:
        created = [r for r in self.asked if (r.url or "").endswith("/data-export")]
        found: list[dict[str, object]] = []
        for request in created:
            body = cast(object, json.loads(cast(bytes, request.body)))
            assert isinstance(body, dict)
            found.append(cast(dict[str, object], body))
        return found


@pytest.fixture(autouse=True)
def no_waiting(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(northbeam, "POLL_SECONDS", 0.0)


class Fake(Protocol):
    def __call__(
        self,
        files: list[list[Row]],
        status: str = "SUCCESS",
        header: list[str] | None = None,
    ) -> FakeNorthbeam: ...


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> Fake:
    def install(
        files: list[list[Row]],
        status: str = "SUCCESS",
        header: list[str] | None = None,
    ) -> FakeNorthbeam:
        found = FakeNorthbeam(files, status, header=header or list(CSV_FIELDS))
        return found.install(monkeypatch)

    return install


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(root / DATABASE, sql)


SOURCE = windowed(ZONE)


def ticked(schedule: dg.ScheduleDefinition, at: datetime) -> dg.RunRequest:
    """The one run ``schedule`` asks for at ``at``."""
    with (
        dg.instance_for_test() as instance,
        dg.build_schedule_context(
            instance=instance, scheduled_execution_time=at
        ) as context,
    ):
        data = schedule.evaluate_tick(context)
    [request] = data.run_requests or []
    return request


def test_a_window_exports_its_local_days_and_loads_every_file(
    tmp_path: Path, fake: Fake
) -> None:
    files = [[sale("2026-11-01"), sale("2026-11-02")], [sale("2026-11-02", "a2")]]
    northbeam_api = fake(files)

    report = load(SOURCE, write_settings(tmp_path), (START, END), ["sales"])

    assert report["sales_rows"] == 3
    body = northbeam_api.body()
    assert body["period_type"] == "FIXED"
    assert body["period_options"] == {
        "period_starting_at": "2026-11-01T00:00:00Z",
        "period_ending_at": "2026-11-02T23:59:59Z",
    }
    assert body["level"] == "ad"
    assert body["options"] == {
        "export_aggregation": "DATE",
        "remove_zero_spend": False,
        "aggregate_data": False,
        "include_ids": True,
        "include_kind_and_platform": True,
    }
    assert body["attribution_options"] == {
        "attribution_models": ["last_touch", "northbeam_custom__va"],
        "accounting_modes": ["cash", "accrual"],
        "attribution_windows": ["1", "7"],
    }
    metrics = body["metrics"]
    assert isinstance(metrics, list)
    assert {"id": "txns", "label": "transactions"} in metrics
    # Accrual rows carry their revenue in revAttributed, cash rows in rev.
    assert {"id": "revAttributed", "label": "revenue_attributed"} in metrics
    for request in northbeam_api.to(API):
        assert request.headers["Authorization"] == NORTHBEAM_KEY
        assert request.headers["Data-Client-ID"] == NORTHBEAM_CLIENT
    downloads = northbeam_api.to(FILES)
    assert len(downloads) == 2
    assert all("Authorization" not in r.headers for r in downloads)
    assert all("Data-Client-ID" not in r.headers for r in downloads)
    assert rows(
        tmp_path,
        "select date, ad_id, spend, transactions, revenue "
        "from raw_northbeam.sales order by date, ad_id",
    ) == [
        (date(2026, 11, 1), "a1", "2004.4100000000003", "1.5", ""),
        (date(2026, 11, 2), "a1", "2004.4100000000003", "1.5", ""),
        (date(2026, 11, 2), "a2", "2004.4100000000003", "1.5", ""),
    ]


def test_the_long_windows_are_their_own_export_and_table(
    tmp_path: Path, fake: Fake
) -> None:
    northbeam_api = fake(
        [
            [
                sale("2026-11-01", attribution_window="7"),
                sale("2026-11-01", attribution_window="90"),
            ]
        ]
    )

    report = load(SOURCE, write_settings(tmp_path), (START, END))

    assert report["sales_rows"] == report["sales_long_windows_rows"] == 1
    assert sorted(
        json.dumps(body["attribution_options"]) for body in northbeam_api.bodies()
    ) == [
        json.dumps(
            {
                "attribution_models": ["last_touch", "northbeam_custom__va"],
                "accounting_modes": modes,
                "attribution_windows": windows,
            }
        )
        for modes, windows in (
            (["accrual"], ["14", "30", "90"]),
            (["cash", "accrual"], ["1", "7"]),
        )
    ]
    assert rows(
        tmp_path,
        "select date, attribution_window from raw_northbeam.sales_long_windows",
    ) == [(date(2026, 11, 1), "90")]


def test_rows_of_modes_and_windows_not_asked_for_are_left_out(
    tmp_path: Path, fake: Fake
) -> None:
    cash = {"accounting_mode": "Cash snapshot", "attribution_window": "lifetime"}
    # Northbeam sends cash rows even to an accrual-only export, and leaves
    # out windows the account has not turned on.
    _ = fake(
        [
            [
                sale("2026-11-01", **cash),
                sale("2026-11-01", attribution_window="30"),
                sale("2026-11-01", attribution_window="7"),
            ]
        ]
    )

    report = load(SOURCE, write_settings(tmp_path), (START, END))

    assert report["sales_rows"] == 2
    assert report["sales_long_windows_rows"] == 1
    assert rows(
        tmp_path,
        "select accounting_mode, attribution_window "
        "from raw_northbeam.sales_long_windows",
    ) == [("Accrual performance", "30")]


def test_a_refused_export_names_northbeams_reason(tmp_path: Path, fake: Fake) -> None:
    northbeam_api = fake([[]])
    reason = '{"detail": "attribution_windows must be one of 1, 3, 7"}'
    northbeam_api.refused = (422, reason)

    with pytest.raises(Exception, match="HTTP 422.*must be one of 1, 3, 7"):
        _ = load(SOURCE, write_settings(tmp_path), (START, END), ["sales"])


def test_a_day_read_again_replaces_all_of_its_rows(tmp_path: Path, fake: Fake) -> None:
    env = write_settings(tmp_path)
    _ = fake([[sale("2026-11-01"), sale("2026-11-02"), sale("2026-11-02", "a2")]])
    _ = load(SOURCE, env, (START, END), ["sales"])
    second = datetime(2026, 11, 2, 8, tzinfo=UTC)
    _ = fake([[sale("2026-11-02", spend="10")]])

    _ = load(SOURCE, env, (second, END), ["sales"])

    assert rows(
        tmp_path,
        "select date, ad_id, spend from raw_northbeam.sales order by date, ad_id",
    ) == [
        (date(2026, 11, 1), "a1", "2004.4100000000003"),
        (date(2026, 11, 2), "a1", "10"),
    ]


def test_each_model_mode_and_window_is_its_own_row(tmp_path: Path, fake: Fake) -> None:
    cash = {"accounting_mode": "Cash snapshot", "attribution_window": "lifetime"}
    _ = fake(
        [
            [
                sale("2026-11-01"),
                sale("2026-11-01", attribution_window="7"),
                sale("2026-11-01", attribution_model="Clicks + Modeled Views"),
                sale("2026-11-01", **cash),
            ]
        ]
    )

    report = load(SOURCE, write_settings(tmp_path), (START, END), ["sales"])

    assert report["sales_rows"] == 4
    assert rows(
        tmp_path,
        "select attribution_model_id, accounting_mode, attribution_window "
        "from raw_northbeam.sales order by all",
    ) == [
        ("last_touch", "Accrual performance", "1"),
        ("last_touch", "Accrual performance", "7"),
        ("last_touch", "Cash snapshot", "lifetime"),
        ("northbeam_custom__va", "Accrual performance", "1"),
    ]


def test_a_changed_header_fails_the_load_without_the_signed_query(
    tmp_path: Path, fake: Fake
) -> None:
    header = [name for name in CSV_FIELDS if name != "revenue"] + ["rev"]
    _ = fake([[]], header=header)

    with pytest.raises(Exception, match="sales-0.csv has columns") as failed:
        _ = load(SOURCE, write_settings(tmp_path), (START, END), ["sales"])

    assert "X-Goog-Signature" not in str(failed.value)


def test_a_row_outside_the_window_fails_the_load(tmp_path: Path, fake: Fake) -> None:
    _ = fake([[sale("2026-11-03")]])

    with pytest.raises(Exception, match="outside 2026-11-01 to 2026-11-02"):
        _ = load(SOURCE, write_settings(tmp_path), (START, END), ["sales"])


def test_a_failed_export_fails_the_load(tmp_path: Path, fake: Fake) -> None:
    _ = fake([[]], status="ERROR")

    with pytest.raises(Exception, match="export-1 ended ERROR"):
        _ = load(SOURCE, write_settings(tmp_path), (START, END), ["sales"])


def test_a_model_northbeam_does_not_list_fails_the_load(
    tmp_path: Path, fake: Fake
) -> None:
    _ = fake([[sale("2026-11-01", attribution_model="Linear")]])

    with pytest.raises(Exception, match="names attribution model 'Linear'"):
        _ = load(SOURCE, write_settings(tmp_path), (START, END), ["sales"])


def test_missing_settings_fail_before_any_request(tmp_path: Path, fake: Fake) -> None:
    northbeam_api = fake([])
    env = write_settings(tmp_path, {"northbeam": {"api_key": NORTHBEAM_KEY}})

    with pytest.raises(ValueError, match="northbeam.json must set client_id"):
        _ = load(SOURCE, env, (START, END))

    assert not northbeam_api.asked


def test_both_tables_are_daily_assets_and_sunday_rereads_the_long_windows(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = write_settings(tmp_path)
    body = (
        "sources:\n  northbeam:\n    history_start: 2026-01-01\n"
        "    schedule: {refresh: daily}\n"
    )
    loaded = build_definitions(client(monkeypatch, tmp_path, body, ZONE), env)
    graph = loaded.resolve_asset_graph()

    def key(table: str) -> dg.AssetKey:
        return dg.AssetKey(["raw", "northbeam", table])

    tables = {key("sales"), key("sales_long_windows")}
    assert set(graph.get_all_asset_keys()) == tables
    assert all(graph.get(found).is_partitioned for found in tables)
    sunday = datetime(2026, 11, 22, 9, 20, tzinfo=UTC)
    refresh, weekly = (
        ticked(loaded.resolve_schedule_def(f"northbeam_{name}_schedule"), sunday)
        for name in ("refresh", "weekly")
    )
    assert refresh.asset_selection is None
    assert (refresh.tags[RANGE_START], refresh.tags[RANGE_END]) == (
        "2026-11-15",
        "2026-11-22",
    )
    assert weekly.asset_selection == [key("sales_long_windows")]
    # 90 days, and the 6 until next Sunday, before today.
    assert (weekly.tags[RANGE_START], weekly.tags[RANGE_END]) == (
        "2026-08-18",
        "2026-11-22",
    )
    job = loaded.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/dataset"] == "raw_northbeam"
    assert job.tags.get("analytics/startable") == "true"
