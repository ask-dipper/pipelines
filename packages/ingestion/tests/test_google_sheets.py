"""Google Sheets loads each tab it is given in full, against an offline fake
of the Sheets ``values`` endpoint, and the reference Dagster consumer runs
one unpartitioned asset per tab."""

import json
from collections.abc import Mapping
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
WINDOW = (datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 2, tzinfo=UTC))
PRODUCTS = SheetTab("products", "sheet-1", "Product catalog")
PRICES = SheetTab("prices", "sheet-2", "Bob's {prices}")
LISTED = """\
sources:
  google_sheets:
    sheets:
      - {table: products, spreadsheet_id: sheet-1, tab: Product catalog}
      - {table: prices, spreadsheet_id: sheet-2, tab: "Bob's {prices}"}
"""
Values = list[list[object]]


class FakeSheets:
    """Answers each tab's ``values`` by its spreadsheet and A1 range."""

    def __init__(self, tabs: dict[tuple[str, str], Values]) -> None:
        self.tabs = tabs
        self.asked: list[tuple[str, str, dict[str, list[str]]]] = []
        self.headers: set[str] = set()

    def install(
        self, adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
    ) -> "FakeSheets":
        def token(_env: Mapping[str, str]) -> str:
            return TOKEN

        monkeypatch.setattr(source, "access_token", token)
        _ = adapter(HOST, self.answer)
        return self

    def answer(self, request: requests.PreparedRequest) -> str:
        parts = urlsplit(request.url or "")
        spreadsheet, _, title = parts.path.removeprefix("/v4/spreadsheets/").partition(
            "/values/"
        )
        self.asked.append((spreadsheet, unquote(title), parse_qs(parts.query)))
        self.headers.add(str(request.headers.get("Authorization")))
        values = self.tabs[(spreadsheet, unquote(title))]
        return json.dumps(
            {"range": title, "majorDimension": "ROWS"}
            | ({"values": values} if values else {})
        )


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


def test_each_tab_loads_as_displayed_text_keyed_by_its_first_row(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeSheets(
        {
            ("sheet-1", "'Product catalog'"): CATALOG,
            ("sheet-2", "'Bob''s {prices}'"): [["Day"], ["1/2/2026"]],
        }
    ).install(throttled_adapter, monkeypatch)

    report = load(source.snapshot((PRODUCTS, PRICES)), environment(tmp_path), WINDOW)

    assert (report["products_rows"], report["prices_rows"]) == (3, 1)
    assert fake.headers == {f"Bearer {TOKEN}"}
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
    tabs: dict[tuple[str, str], Values] = {
        ("sheet-1", "'Product catalog'"): CATALOG,
        ("sheet-2", "'Bob''s {prices}'"): [["Day"], ["1/2/2026"]],
    }
    fake = FakeSheets(tabs).install(throttled_adapter, monkeypatch)
    env = environment(tmp_path)
    sheets = source.snapshot((PRODUCTS, PRICES))
    _ = load(sheets, env, WINDOW)

    tabs[("sheet-1", "'Product catalog'")] = [["SKU"], ["C-3"]]
    fake.asked.clear()
    report = load(sheets, env, WINDOW, ["products"])

    assert [title for _, title, _ in fake.asked] == ["'Product catalog'"]
    assert report["products_rows"] == 1
    assert rows(tmp_path, "select sku from raw_google_sheets.products") == [("C-3",)]
    assert rows(tmp_path, "select count(*) from raw_google_sheets.prices") == [(1,)]


def test_a_tab_emptied_upstream_empties_its_table(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs: dict[tuple[str, str], Values] = {("sheet-1", "'Product catalog'"): CATALOG}
    _ = FakeSheets(tabs).install(throttled_adapter, monkeypatch)
    env = environment(tmp_path)
    sheets = source.snapshot((PRODUCTS,))
    _ = load(sheets, env, WINDOW)

    tabs[("sheet-1", "'Product catalog'")] = []
    report = load(sheets, env, WINDOW)

    assert report["products_rows"] == 0
    assert rows(tmp_path, "select count(*) from raw_google_sheets.products") == [(0,)]


def test_headers_that_name_one_column_twice_fail_the_load(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tabs: dict[tuple[str, str], Values] = {
        ("sheet-1", "'Product catalog'"): [["SKU", "sku "], ["A-1", "A-2"]]
    }
    _ = FakeSheets(tabs).install(throttled_adapter, monkeypatch)

    with pytest.raises(PipelineStepFailed, match="repeats the column sku"):
        _ = load(source.snapshot((PRODUCTS,)), environment(tmp_path), WINDOW)


def test_the_reference_consumer_runs_one_unpartitioned_asset_per_tab(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeSheets(
        {
            ("sheet-1", "'Product catalog'"): CATALOG,
            ("sheet-2", "'Bob''s {prices}'"): [["Day"], ["1/2/2026"]],
        }
    ).install(throttled_adapter, monkeypatch)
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
