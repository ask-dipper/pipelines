"""Google Sheets loads each tab it is given in full, against an offline fake
of the Sheets ``values`` endpoint, and the reference Dagster consumer runs
one unpartitioned asset per tab."""

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

import dagster as dg
import pytest
import requests
from analytics_client_config import SheetTab
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.defs.google_sheets import JOB_NAME, build_definitions
from analytics_ingestion.google_sheets import source
from analytics_ingestion.kit.windowed import load
from tests.client_files import client
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import raw_rows
from tests.source_environment import write_settings

HOST = "sheets.googleapis.com"
TOKEN = "fixture-sheets-token"
ZONE = "America/New_York"
WINDOW = (datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 2, tzinfo=UTC))
PRODUCTS = SheetTab("products", "sheet-1", 0)
PRICES = SheetTab("prices", "sheet-2", 1789)
DAILY = SheetTab("stock", "sheet-1", 42, daily_snapshots=True)
LISTED = """\
sources:
  google_sheets:
    sheets:
      - {table: products, spreadsheet_id: sheet-1, tab_id: 0}
      - {table: prices, spreadsheet_id: sheet-2, tab_id: 1789}
"""
Values = list[list[object]]


@dataclass
class FakeTab:
    """One tab as Google holds it: its title, which a person can change, and
    its cells."""

    title: str
    values: Values


class FakeSheets:
    """Answers a spreadsheet's tab list, and each tab's ``values`` by its
    spreadsheet and A1 range, from tabs keyed by spreadsheet and tab ID."""

    def __init__(self, tabs: dict[tuple[str, int], FakeTab]) -> None:
        self.tabs = tabs
        self.asked: list[tuple[str, str, dict[str, list[str]]]] = []
        self.listed: list[str] = []
        self.headers: set[str] = set()

    def install(
        self, adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
    ) -> "FakeSheets":
        def token(_env: Mapping[str, str]) -> str:
            return TOKEN

        monkeypatch.setattr(source, "access_token", token)
        _ = adapter(HOST, self.answer, self.status)
        return self

    def status(self, request: requests.PreparedRequest) -> int:
        spreadsheet = self.spreadsheet(request)
        return 200 if any(held == spreadsheet for held, _ in self.tabs) else 404

    def spreadsheet(self, request: requests.PreparedRequest) -> str:
        path = urlsplit(request.url or "").path.removeprefix("/v4/spreadsheets/")
        return path.partition("/values/")[0]

    def answer(self, request: requests.PreparedRequest) -> str:
        parts = urlsplit(request.url or "")
        spreadsheet = self.spreadsheet(request)
        self.headers.add(str(request.headers.get("Authorization")))
        _, values, quoted = parts.path.partition("/values/")
        if not values:
            self.listed.append(spreadsheet)
            assert parse_qs(parts.query)["fields"] == [
                "sheets.properties(sheetId,title)"
            ]
            return json.dumps({"sheets": self.sheets(spreadsheet)})
        title = unquote(quoted)
        self.asked.append((spreadsheet, title, parse_qs(parts.query)))
        [tab] = [
            tab
            for (held, _), tab in self.tabs.items()
            if held == spreadsheet and "'" + tab.title.replace("'", "''") + "'" == title
        ]
        return json.dumps(
            {"range": title, "majorDimension": "ROWS"}
            | ({"values": tab.values} if tab.values else {})
        )

    def sheets(self, spreadsheet: str) -> list[dict[str, object]]:
        return [
            # An API may leave a default value, such as a zero ID, out.
            {"properties": {"title": tab.title} | ({"sheetId": id_} if id_ else {})}
            for (held, id_), tab in self.tabs.items()
            if held == spreadsheet
        ]


def environment(root: Path) -> dict[str, str]:
    return write_settings(root)


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(root / "state/google_sheets/local/google_sheets.duckdb", sql)


CATALOG: Values = [
    ["SKU ", "Product Name", "", "Price", "Updated"],
    ["A-1", "Blanket", "note", "$10.00", "2026-01-05T00:00:00Z"],
    [],
    ["0042", "", "", "12"],
    ["B-2"],
]


def both() -> dict[tuple[str, int], FakeTab]:
    return {
        ("sheet-1", 0): FakeTab("Product catalog", CATALOG),
        ("sheet-2", 1789): FakeTab("Bob's {prices}", [["Day"], ["1/2/2026"]]),
    }


def run_at(hour: int, minute: int = 0) -> tuple[datetime, datetime]:
    """The window of a run that starts at this UTC time on 2 January 2026."""
    return (WINDOW[0], datetime(2026, 1, 2, hour, minute, tzinfo=UTC))


def test_each_tab_loads_as_displayed_text_keyed_by_its_first_row(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeSheets(both()).install(throttled_adapter, monkeypatch)

    sheets = source.snapshot((PRODUCTS, PRICES), ZONE)
    report = load(sheets, environment(tmp_path), WINDOW)

    assert (report["products_rows"], report["prices_rows"]) == (3, 1)
    assert fake.headers == {f"Bearer {TOKEN}"}
    assert sorted(fake.listed) == ["sheet-1", "sheet-2"]
    assert {params["valueRenderOption"][0] for _, _, params in fake.asked} == {
        "FORMATTED_VALUE"
    }
    # A blank row and a column without a header are left out; a missing cell
    # is null; every value stays the sheet's text, even one shaped like a time.
    assert rows(
        tmp_path,
        "select sku, product_name, price, updated "
        "from raw_google_sheets.products order by 1",
    ) == [
        ("0042", None, "12", None),
        ("A-1", "Blanket", "$10.00", "2026-01-05T00:00:00Z"),
        ("B-2", None, None, None),
    ]
    assert rows(
        tmp_path,
        "select distinct data_type from information_schema.columns "
        "where table_name = 'products' and column_name not like '_dlt%'",
    ) == [("VARCHAR",)]


def test_a_load_replaces_each_tab_and_reads_only_the_tabs_asked_for(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs = both()
    fake = FakeSheets(tabs).install(throttled_adapter, monkeypatch)
    env = environment(tmp_path)
    sheets = source.snapshot((PRODUCTS, PRICES), ZONE)
    _ = load(sheets, env, WINDOW)

    tabs[("sheet-1", 0)].values = [["SKU"], ["C-3"]]
    fake.asked.clear()
    report = load(sheets, env, WINDOW, ["products"])

    assert [title for _, title, _ in fake.asked] == ["'Product catalog'"]
    assert report["products_rows"] == 1
    assert rows(tmp_path, "select sku from raw_google_sheets.products") == [("C-3",)]
    assert rows(tmp_path, "select count(*) from raw_google_sheets.prices") == [(1,)]


def test_a_renamed_tab_still_loads_into_its_table(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs = both()
    fake = FakeSheets(tabs).install(throttled_adapter, monkeypatch)
    env = environment(tmp_path)
    sheets = source.snapshot((PRODUCTS, PRICES), ZONE)
    _ = load(sheets, env, WINDOW)

    tabs[("sheet-1", 0)] = FakeTab("Catalog 2026", [["SKU"], ["C-3"]])
    fake.asked.clear()
    report = load(sheets, env, WINDOW)

    assert ("sheet-1", "'Catalog 2026'") in [
        (held, title) for held, title, _ in fake.asked
    ]
    assert report["products_rows"] == 1
    assert rows(tmp_path, "select sku from raw_google_sheets.products") == [("C-3",)]


def test_a_tab_that_is_gone_fails_the_run_before_any_tab_loads(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs = both()
    tabs[("sheet-1", 7)] = FakeTab("Other", [["A"], ["1"]])
    del tabs[("sheet-1", 0)]
    fake = FakeSheets(tabs).install(throttled_adapter, monkeypatch)

    with pytest.raises(ValueError, match="Spreadsheet sheet-1 has no tab with ID 0"):
        _ = load(
            source.snapshot((PRODUCTS, PRICES), ZONE), environment(tmp_path), WINDOW
        )

    assert fake.asked == []
    assert not (tmp_path / "state/google_sheets/local/google_sheets.duckdb").exists()


def test_a_spreadsheet_google_will_not_show_fails_naming_it(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeSheets({}).install(throttled_adapter, monkeypatch)

    with pytest.raises(ValueError, match="can't read spreadsheet sheet-1: share it"):
        _ = load(source.snapshot((PRODUCTS,), ZONE), environment(tmp_path), WINDOW)


def test_a_tab_emptied_upstream_empties_its_table(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs = {("sheet-1", 0): FakeTab("Product catalog", CATALOG)}
    _ = FakeSheets(tabs).install(throttled_adapter, monkeypatch)
    env = environment(tmp_path)
    sheets = source.snapshot((PRODUCTS,), ZONE)
    _ = load(sheets, env, WINDOW)

    tabs[("sheet-1", 0)].values = []
    report = load(sheets, env, WINDOW)

    assert report["products_rows"] == 0
    assert rows(tmp_path, "select count(*) from raw_google_sheets.products") == [(0,)]


def test_daily_snapshots_keep_one_copy_per_reporting_day(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs = {
        ("sheet-1", 42): FakeTab("Stock", [["SKU", "On hand"], ["A-1", "5"]]),
        ("sheet-1", 0): FakeTab("Product catalog", [["SKU"], ["A-1"]]),
    }
    _ = FakeSheets(tabs).install(throttled_adapter, monkeypatch)
    env = environment(tmp_path)
    sheets = source.snapshot((DAILY, PRODUCTS), ZONE)
    copies = (
        "select cast(_snapshot_date as varchar), sku, on_hand "
        "from raw_google_sheets.stock order by 1, 2"
    )

    # 22:00 and 23:30 on 1 January in New York, then 00:30 on 2 January: one
    # UTC date, two reporting days.
    _ = load(sheets, env, run_at(3))
    tabs[("sheet-1", 42)].values = [["SKU", "On hand"], ["A-1", "4"], ["B-2", "9"]]
    _ = load(sheets, env, run_at(4, 30))

    assert rows(tmp_path, copies) == [
        ("2026-01-01", "A-1", "4"),
        ("2026-01-01", "B-2", "9"),
    ]

    tabs[("sheet-1", 42)].values = [["SKU", "On hand"], ["A-1", "3"]]
    tabs[("sheet-1", 0)].values = [["SKU"], ["C-3"]]
    _ = load(sheets, env, run_at(5, 30))

    assert rows(tmp_path, copies) == [
        ("2026-01-01", "A-1", "4"),
        ("2026-01-01", "B-2", "9"),
        ("2026-01-02", "A-1", "3"),
    ]
    # The tab beside it, without the setting, is still replaced.
    assert rows(tmp_path, "select sku from raw_google_sheets.products") == [("C-3",)]
    assert rows(
        tmp_path,
        "select data_type from information_schema.columns "
        "where table_schema = 'raw_google_sheets' and table_name = 'stock' "
        "and column_name = '_snapshot_date'",
    ) == [("DATE",)]


def test_a_daily_tab_may_not_name_a_column_like_the_snapshot_day(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs = {("sheet-1", 42): FakeTab("Stock", [["SKU", "_Snapshot Date"], ["A", "x"]])}
    _ = FakeSheets(tabs).install(throttled_adapter, monkeypatch)

    with pytest.raises(PipelineStepFailed, match="names a column _snapshot_date"):
        _ = load(source.snapshot((DAILY,), ZONE), environment(tmp_path), WINDOW)


def test_headers_that_name_one_column_twice_fail_the_load(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs = {("sheet-1", 0): FakeTab("Product catalog", [["SKU", "sku "], ["A", "B"]])}
    _ = FakeSheets(tabs).install(throttled_adapter, monkeypatch)

    with pytest.raises(PipelineStepFailed, match="repeats the column sku"):
        _ = load(source.snapshot((PRODUCTS,), ZONE), environment(tmp_path), WINDOW)


def test_the_reference_consumer_runs_one_unpartitioned_asset_per_tab(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeSheets(both()).install(throttled_adapter, monkeypatch)
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    defs = build_definitions(client(monkeypatch, tmp_path, LISTED), env)
    graph = defs.resolve_asset_graph()
    keys = {
        dg.AssetKey(["raw", "google_sheets", name]) for name in ("products", "prices")
    }

    assert set(graph.get_all_asset_keys()) == keys
    assert not any(graph.get(key).is_partitioned for key in keys)
    assert not defs.schedules

    job = defs.resolve_job_def(JOB_NAME)
    with dg.instance_for_test() as instance:
        products = dg.AssetKey(["raw", "google_sheets", "products"])
        result = job.execute_in_process(instance=instance, asset_selection=[products])
        assert result.success
        event = instance.get_latest_materialization_event(products)

    assert [title for _, title, _ in fake.asked] == ["'Product catalog'"]
    assert event is not None and event.asset_materialization is not None
    assert event.asset_materialization.metadata["dagster/row_count"].value == 3


def test_a_schedule_block_adds_a_stopped_refresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    body = LISTED + "    schedule: {refresh: hourly}\n"
    defs = build_definitions(client(monkeypatch, tmp_path, body), environment(tmp_path))

    [schedule] = list(defs.schedules or [])
    assert isinstance(schedule, dg.ScheduleDefinition)
    assert schedule.job_name == JOB_NAME
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
