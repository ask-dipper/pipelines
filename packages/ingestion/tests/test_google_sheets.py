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
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE
from analytics_client_config.sources.google_sheets import SheetTab
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.defs.sources import build_definitions
from analytics_ingestion.google_sheets import source
from analytics_ingestion.kit import partitioned
from analytics_ingestion.kit.settings_file import SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource, load
from tests.client_files import client
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import source_rows
from tests.source_environment import SETTINGS, SHEETS_CONNECTION, write_settings

HOST = "sheets.googleapis.com"
ZONE = "America/New_York"
WINDOW = (datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 2, tzinfo=UTC))
PRODUCTS = SheetTab("products", "sheet-1", 0)
PRICES = SheetTab("prices", "sheet-2", 1789)
DAILY = SheetTab("stock", "sheet-1", 42, daily_snapshots=True)
JOB = "google_sheets_c_products_load"
PRICES_JOB = "google_sheets_c_prices_load"
OTHER_JOB = "google_sheets_d_products_load"
LISTED = """\
sources:
  google_sheets:
    c:
      tables:
        products: {spreadsheet_id: sheet-1, tab_id: 0}
        prices: {spreadsheet_id: sheet-2, tab_id: 1789}
    d:
      tables:
        products: {spreadsheet_id: sheet-3, tab_id: 5}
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
        def token(_env: Mapping[str, str], file: SettingsFile) -> str:
            return token_of(file.name)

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


def token_of(settings: str) -> str:
    """The fake token for the service account in ``<settings>.json``."""
    return f"token-for-{settings}"


def environment(root: Path) -> dict[str, str]:
    """Every settings file, with one for connections ``c`` and ``d`` too."""
    account = SETTINGS[f"google_sheets_{SHEETS_CONNECTION}"]
    return write_settings(
        root, {"google_sheets_c": account, "google_sheets_d": account}
    )


def rows(
    root: Path, sql: str, name: str = SHEETS_CONNECTION
) -> list[tuple[object, ...]]:
    """``sql`` against connection ``name``'s local raw file, ``raw_<name>``."""
    return source_rows(root, f"google_sheets.{name}", sql)


def snapshot(tabs: tuple[SheetTab, ...]) -> WindowedSource:
    return source.snapshot(SHEETS_CONNECTION, tabs, ZONE)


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

    report = load(snapshot((PRODUCTS, PRICES)), environment(tmp_path), WINDOW)

    assert (report["products_rows"], report["prices_rows"]) == (3, 1)
    assert fake.headers == {f"Bearer {token_of('google_sheets_catalog')}"}
    assert sorted(fake.listed) == ["sheet-1", "sheet-2"]
    assert {params["valueRenderOption"][0] for _, _, params in fake.asked} == {
        "FORMATTED_VALUE"
    }
    # A blank row and a column without a header are left out; a missing cell
    # is null; every value stays the sheet's text, even one shaped like a time.
    assert rows(
        tmp_path,
        "select sku, product_name, price, updated "
        "from raw_google_sheets_catalog.products order by 1",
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
    sheets = snapshot((PRODUCTS, PRICES))
    _ = load(sheets, env, WINDOW)

    tabs[("sheet-1", 0)].values = [["SKU"], ["C-3"]]
    fake.asked.clear()
    report = load(sheets, env, WINDOW, ["products"])

    assert [title for _, title, _ in fake.asked] == ["'Product catalog'"]
    assert report["products_rows"] == 1
    assert rows(tmp_path, "select sku from raw_google_sheets_catalog.products") == [
        ("C-3",)
    ]
    assert rows(tmp_path, "select count(*) from raw_google_sheets_catalog.prices") == [
        (1,)
    ]


def test_a_renamed_tab_still_loads_into_its_table(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs = both()
    fake = FakeSheets(tabs).install(throttled_adapter, monkeypatch)
    env = environment(tmp_path)
    sheets = snapshot((PRODUCTS, PRICES))
    _ = load(sheets, env, WINDOW)

    tabs[("sheet-1", 0)] = FakeTab("Catalog 2026", [["SKU"], ["C-3"]])
    fake.asked.clear()
    report = load(sheets, env, WINDOW)

    assert ("sheet-1", "'Catalog 2026'") in [
        (held, title) for held, title, _ in fake.asked
    ]
    assert report["products_rows"] == 1
    assert rows(tmp_path, "select sku from raw_google_sheets_catalog.products") == [
        ("C-3",)
    ]


def test_a_tab_that_is_gone_fails_only_the_loads_that_read_it(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs = both()
    tabs[("sheet-2", 7)] = tabs.pop(("sheet-2", 1789))
    fake = FakeSheets(tabs).install(throttled_adapter, monkeypatch)
    env = environment(tmp_path)
    sheets = snapshot((PRODUCTS, PRICES))

    report = load(sheets, env, WINDOW, ["products"])
    assert fake.listed == ["sheet-1"]
    gone = "Spreadsheet sheet-2 has no tab with ID 1789, which loads prices"
    with pytest.raises(PipelineStepFailed, match=gone):
        _ = load(sheets, env, WINDOW, ["prices"])

    assert report["products_rows"] == 3
    assert [title for _, title, _ in fake.asked] == ["'Product catalog'"]
    assert rows(
        tmp_path, "select count(*) from raw_google_sheets_catalog.products"
    ) == [(3,)]


def test_a_spreadsheet_google_will_not_show_fails_naming_it(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeSheets({}).install(throttled_adapter, monkeypatch)

    with pytest.raises(
        PipelineStepFailed, match="can't read spreadsheet sheet-1: share"
    ):
        _ = load(snapshot((PRODUCTS,)), environment(tmp_path), WINDOW)


def test_a_tab_emptied_upstream_empties_its_table(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs = {("sheet-1", 0): FakeTab("Product catalog", CATALOG)}
    _ = FakeSheets(tabs).install(throttled_adapter, monkeypatch)
    env = environment(tmp_path)
    sheets = snapshot((PRODUCTS,))
    _ = load(sheets, env, WINDOW)

    tabs[("sheet-1", 0)].values = []
    report = load(sheets, env, WINDOW)

    assert report["products_rows"] == 0
    assert rows(
        tmp_path, "select count(*) from raw_google_sheets_catalog.products"
    ) == [(0,)]


def test_daily_snapshots_keep_one_copy_per_reporting_day(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs = {
        ("sheet-1", 42): FakeTab("Stock", [["SKU", "On hand"], ["A-1", "5"]]),
        ("sheet-1", 0): FakeTab("Product catalog", [["SKU"], ["A-1"]]),
    }
    _ = FakeSheets(tabs).install(throttled_adapter, monkeypatch)
    env = environment(tmp_path)
    sheets = snapshot((DAILY, PRODUCTS))
    copies = (
        "select cast(_snapshot_date as varchar), sku, on_hand "
        "from raw_google_sheets_catalog.stock order by 1, 2"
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
    assert rows(tmp_path, "select sku from raw_google_sheets_catalog.products") == [
        ("C-3",)
    ]
    assert rows(
        tmp_path,
        "select data_type from information_schema.columns "
        "where table_schema = 'raw_google_sheets_catalog' and table_name = 'stock' "
        "and column_name = '_snapshot_date'",
    ) == [("DATE",)]


def test_a_daily_tab_may_not_name_a_column_like_the_snapshot_day(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs = {("sheet-1", 42): FakeTab("Stock", [["SKU", "_Snapshot Date"], ["A", "x"]])}
    _ = FakeSheets(tabs).install(throttled_adapter, monkeypatch)

    with pytest.raises(PipelineStepFailed, match="names a column _snapshot_date"):
        _ = load(snapshot((DAILY,)), environment(tmp_path), WINDOW)


def test_headers_that_name_one_column_twice_fail_the_load(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs = {("sheet-1", 0): FakeTab("Product catalog", [["SKU", "sku "], ["A", "B"]])}
    _ = FakeSheets(tabs).install(throttled_adapter, monkeypatch)

    with pytest.raises(PipelineStepFailed, match="repeats the column sku"):
        _ = load(snapshot((PRODUCTS,)), environment(tmp_path), WINDOW)


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str = LISTED
) -> dg.Definitions:
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return build_definitions(
        client(monkeypatch, tmp_path, body), env, sources=("google_sheets",)
    )


def key(connection: str, table: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", "google_sheets", connection, table])


def test_each_connection_runs_one_unpartitioned_asset_per_tab(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeSheets(
        both() | {("sheet-3", 5): FakeTab("Stock", [["SKU"], ["Z-9"]])}
    ).install(throttled_adapter, monkeypatch)
    defs = definitions(monkeypatch, tmp_path)
    graph = defs.resolve_asset_graph()
    keys = {key("c", "products"), key("c", "prices"), key("d", "products")}

    assert set(graph.get_all_asset_keys()) == keys
    assert not any(graph.get(asset).is_partitioned for asset in keys)
    assert not defs.schedules
    tags = {
        job: defs.resolve_job_def(job).tags[EXCLUSIVE_RESOURCE]
        for job in (JOB, PRICES_JOB, OTHER_JOB)
    }
    assert tags == {
        JOB: "google-sheets-c",
        PRICES_JOB: "google-sheets-c",
        OTHER_JOB: "google-sheets-d",
    }

    with dg.instance_for_test() as instance:
        products = key("c", "products")
        job = defs.resolve_job_def(JOB)
        result = job.execute_in_process(instance=instance)
        assert result.success
        event = instance.get_latest_materialization_event(products)
        assert instance.get_latest_materialization_event(key("c", "prices")) is None
        stock = defs.resolve_job_def(OTHER_JOB)
        assert stock.execute_in_process(instance=instance).success

    assert [title for _, title, _ in fake.asked] == ["'Product catalog'", "'Stock'"]
    assert fake.headers == {
        f"Bearer {token_of('google_sheets_c')}",
        f"Bearer {token_of('google_sheets_d')}",
    }
    assert event is not None and event.asset_materialization is not None
    assert event.asset_materialization.metadata["dagster/row_count"].value == 3
    assert rows(tmp_path, "select sku from raw_google_sheets_d.products", "d") == [
        ("Z-9",)
    ]
    assert rows(tmp_path, "select count(*) from raw_google_sheets_c.products", "c") == [
        (3,)
    ]


def test_a_tab_that_is_gone_fails_only_its_own_job(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs = both() | {("sheet-3", 5): FakeTab("Stock", [["SKU"], ["Z-9"]])}
    # A gone tab fails every time; do not wait out the retries.
    monkeypatch.setattr(partitioned, "RETRY", dg.RetryPolicy(max_retries=0))
    tabs[("sheet-2", 7)] = tabs.pop(("sheet-2", 1789))
    fake = FakeSheets(tabs).install(throttled_adapter, monkeypatch)
    defs = definitions(monkeypatch, tmp_path)

    with dg.instance_for_test() as instance:
        products = defs.resolve_job_def(JOB).execute_in_process(instance=instance)
        listed = list(fake.listed)
        gone = defs.resolve_job_def(PRICES_JOB).execute_in_process(
            instance=instance, raise_on_error=False
        )

    assert products.success
    assert listed == ["sheet-1"]
    assert rows(tmp_path, "select count(*) from raw_google_sheets_c.products", "c") == [
        (3,)
    ]
    assert not gone.success
    [failure] = [event for event in gone.all_events if event.is_step_failure]
    assert failure.step_failure_data.error is not None
    assert "Spreadsheet sheet-2 has no tab with ID 1789, which loads prices" in (
        failure.step_failure_data.error.to_string()
    )


def test_a_schedule_block_adds_a_stopped_refresh_for_each_tab(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    prices_with_schedule = (
        "        prices: {spreadsheet_id: sheet-2, tab_id: 1789, "
        "schedule: {refresh: daily}}\n"
    )
    body = LISTED.replace(
        "        prices: {spreadsheet_id: sheet-2, tab_id: 1789}\n",
        prices_with_schedule,
    ).replace("    d:\n", "      schedule: {refresh: hourly}\n    d:\n")
    defs = definitions(monkeypatch, tmp_path, body)

    by_job = {
        s.job_name: s
        for s in (defs.schedules or [])
        if isinstance(s, dg.ScheduleDefinition)
    }
    assert set(by_job) == {JOB, PRICES_JOB}
    assert by_job[JOB].default_status == dg.DefaultScheduleStatus.STOPPED
    # Products inherits its connection's schedule, so its tags name that
    # setting; prices sets its own (ADR 0081).
    assert by_job[JOB].tags["analytics/cadence-setting"] == (
        "sources.google_sheets.c.schedule.refresh"
    )
    assert by_job[JOB].tags["analytics/time-setting"] == (
        "sources.google_sheets.c.schedule.at"
    )
    assert by_job[PRICES_JOB].tags["analytics/cadence-setting"] == (
        "sources.google_sheets.c.tables.prices.schedule.refresh"
    )
    assert by_job[JOB].cron_schedule != by_job[PRICES_JOB].cron_schedule


def test_aliases_precede_normalization_and_exclusions(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tab = SheetTab(
        "products",
        "sheet-1",
        0,
        header_row=2,
        data_start_row=4,
        header_aliases={"Fee %": "fee_pct", "Fee $": "fee_amount"},
        exclude_columns=("Email",),
    )
    values: Values = [
        ["Banner"],
        ["Fee %", "Email", "Fee $"],
        ["Skip"],
        ["2%", "hidden", "$4"],
    ]
    _ = FakeSheets({("sheet-1", 0): FakeTab("Products", values)}).install(
        throttled_adapter, monkeypatch
    )
    _ = load(snapshot((tab,)), environment(tmp_path), WINDOW)
    assert rows(
        tmp_path, "select fee_pct, fee_amount from raw_google_sheets_catalog.products"
    ) == [("2%", "$4")]
    assert not rows(
        tmp_path,
        "select column_name from information_schema.columns "
        "where table_name='products' and column_name='email'",
    )


def test_headers_alone_create_a_text_table(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeSheets({("sheet-1", 0): FakeTab("Products", [["SKU"]])}).install(
        throttled_adapter, monkeypatch
    )
    _ = load(snapshot((PRODUCTS,)), environment(tmp_path), WINDOW)
    assert not rows(tmp_path, "select sku from raw_google_sheets_catalog.products")


def test_only_excluded_cells_leave_an_empty_typed_table(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tab = SheetTab("products", "sheet-1", 0, exclude_columns=("Email",))
    values: Values = [["Email", "SKU"], ["hidden"]]
    _ = FakeSheets({("sheet-1", 0): FakeTab("Products", values)}).install(
        throttled_adapter, monkeypatch
    )
    _ = load(snapshot((tab,)), environment(tmp_path), WINDOW)
    assert not rows(tmp_path, "select sku from raw_google_sheets_catalog.products")


def test_range_is_outside_the_quoted_tab_title() -> None:
    tab = SheetTab("products", "sheet-1", 0, column_range="Z:AA")
    assert unquote(source.path(tab, "Bob's")) == "sheet-1/values/'Bob''s'!Z:AA"
