"""The job that deletes the table one Google Sheets tab loaded (ADR 0068),
against the offline Sheets fake and the local DuckDB target."""

from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config import SheetTab
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, STARTABLE, WORK_LANE

from analytics_ingestion.definitions import defs
from analytics_ingestion.defs.google_sheets_tab_drop import JOB_NAME, METADATA, job
from analytics_ingestion.google_sheets import source
from analytics_ingestion.kit.windowed import load
from tests.client_files import write_client
from tests.conftest import ThrottledAdapter
from tests.dagster_runs import report
from tests.test_google_sheets import (
    WINDOW,
    ZONE,
    FakeSheets,
    FakeTab,
    environment,
    rows,
)

PRODUCTS = SheetTab("products", "sheet-1", 0)
PRICES = SheetTab("prices", "sheet-2", 1789)
STOCK = SheetTab("products", "sheet-3", 5)
# What client.yaml lists once the prices tab is taken out of connection c.
AFTER = """\
sources:
  google_sheets:
    c:
      sheets:
        - {table: products, spreadsheet_id: sheet-1, tab_id: 0}
    d:
      sheets:
        - {table: products, spreadsheet_id: sheet-3, tab_id: 5}
  veracore:
    b: {history_start: 2026-01-01}
"""
TABLES = (
    "select table_name from information_schema.tables "
    "where table_schema = 'raw_c' and table_name not like '_dlt%' order by 1"
)


def tabs() -> dict[tuple[str, int], FakeTab]:
    return {
        ("sheet-1", 0): FakeTab("Product catalog", [["SKU"], ["A-1"], ["B-2"]]),
        ("sheet-2", 1789): FakeTab("Prices", [["Day", "Price"], ["1/2/2026", "$1"]]),
        ("sheet-3", 5): FakeTab("Stock", [["SKU"], ["Z-9"]]),
    }


def loaded(
    root: Path, adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> dict[str, str]:
    """Both connections loaded, then the prices tab taken out of ``c``; the
    environment."""
    _ = FakeSheets(tabs()).install(adapter, monkeypatch)
    env = environment(root)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    _ = load(source.snapshot("c", (PRODUCTS, PRICES), ZONE), env, WINDOW)
    _ = load(source.snapshot("d", (STOCK,), ZONE), env, WINDOW)
    _ = write_client(monkeypatch, root, AFTER)
    return env


@pytest.fixture
def taken_out(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> dict[str, str]:
    return loaded(tmp_path, throttled_adapter, monkeypatch)


def settings(tab: str) -> dict[str, object]:
    return {"ops": {"drop_sheet_tab": {"config": {"tab": tab}}}}


def test_a_drop_deletes_one_tabs_table_and_forgets_its_asset(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = loaded(tmp_path, throttled_adapter, monkeypatch)
    kept = "raw/google_sheets/c/products"
    with dg.instance_for_test() as instance:
        for key in ("raw/google_sheets/c/prices", kept, "raw/google_sheets/d/products"):
            instance.report_runless_asset_event(
                dg.AssetMaterialization(dg.AssetKey(key.split("/")))
            )

        result = job.execute_in_process(
            run_config=settings("c.prices"), instance=instance
        )

        assert report(result) == {
            "tab": "c.prices",
            "dataset": "raw_c",
            "table": "prices",
            "dropped": True,
            "assets": ["raw/google_sheets/c/prices"],
        }
        assert set(report(result)) == set(METADATA)
        left = {"/".join(key.path) for key in instance.get_asset_keys()}
        assert left == {kept, "raw/google_sheets/d/products"}

    assert rows(tmp_path, TABLES, "c") == [("products",)]
    assert rows(tmp_path, "select sku from raw_c.products order by 1", "c") == [
        ("A-1",),
        ("B-2",),
    ]
    assert rows(tmp_path, "select sku from raw_d.products", "d") == [("Z-9",)]


def test_a_drop_run_again_finds_nothing(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = loaded(tmp_path, throttled_adapter, monkeypatch)
    assert report(job.execute_in_process(run_config=settings("c.prices")))["dropped"]

    again = report(job.execute_in_process(run_config=settings("c.prices")))

    assert (again["dropped"], again["assets"]) == (False, [])
    assert rows(tmp_path, TABLES, "c") == [("products",)]


def test_a_tab_of_a_connection_never_loaded_has_nothing_to_drop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name, value in environment(tmp_path).items():
        monkeypatch.setenv(name, value)
    _ = write_client(monkeypatch, tmp_path, AFTER)

    found = report(job.execute_in_process(run_config=settings("c.prices")))

    assert found["dropped"] is False
    # Looking made no warehouse file.
    assert not (tmp_path / "state/c/local/c.duckdb").exists()


@pytest.mark.parametrize(
    ("tab", "reason"),
    [
        ("prices", "is not a tab's name"),
        ("c.prices.x", "is not a tab's name"),
        ("raw_c.prices; drop table x", "is not a tab's name"),
        ('c."prices"', "is not a tab's name"),
        ("C.prices", "is not a tab's name"),
        ("c.", "is not a tab's name"),
        ("zzz.prices", "client.yaml lists no Google Sheets connection zzz"),
        # Another source's connection is not a group of tabs.
        ("b.t", "client.yaml lists no Google Sheets connection b"),
        ("c.products", "client.yaml still lists a tab that loads c.products"),
    ],
)
@pytest.mark.usefixtures("taken_out")
def test_a_drop_refuses_what_is_not_a_tab_taken_out(
    tmp_path: Path, tab: str, reason: str
) -> None:
    with pytest.raises(dg.Failure, match=reason):
        _ = job.execute_in_process(run_config=settings(tab))

    assert rows(tmp_path, TABLES, "c") == [("prices",), ("products",)]


def test_a_drop_waits_for_a_run_of_the_connection(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = loaded(tmp_path, throttled_adapter, monkeypatch)
    with dg.instance_for_test() as instance:
        for run_id, resource in (
            ("other", "google-sheets-d"),
            ("same", "google-sheets-c"),
        ):
            run = dg.DagsterRun(
                "google_sheets_c_load", run_id, tags={EXCLUSIVE_RESOURCE: resource}
            )
            _ = instance.add_run(run.with_status(dg.DagsterRunStatus.STARTED))

        with pytest.raises(dg.Failure, match=r"run of google_sheets.c .*run same"):
            _ = job.execute_in_process(
                run_config=settings("c.prices"), instance=instance
            )

    assert rows(tmp_path, TABLES, "c") == [("prices",), ("products",)]


@pytest.mark.parametrize("daily", [False, True])
def test_a_tab_listed_again_under_a_dropped_name_starts_from_nothing(
    tmp_path: Path, taken_out: dict[str, str], daily: bool
) -> None:
    env = taken_out
    assert report(job.execute_in_process(run_config=settings("c.prices")))["dropped"]

    # Another tab, with other columns, takes the name.
    again = SheetTab("prices", "sheet-3", 5, daily_snapshots=daily)
    _ = load(source.snapshot("c", (PRODUCTS, again), ZONE), env, WINDOW)

    columns = rows(
        tmp_path,
        "select column_name from information_schema.columns "
        "where table_schema = 'raw_c' and table_name = 'prices' "
        "and column_name not like '_dlt%' order by 1",
        "c",
    )
    assert columns == ([("_snapshot_date",), ("sku",)] if daily else [("sku",)])
    assert rows(tmp_path, "select sku from raw_c.prices", "c") == [("Z-9",)]
    assert rows(tmp_path, "select count(*) from raw_c.products", "c") == [(2,)]


def test_the_job_is_startable_serialized_and_defined_without_the_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert STARTABLE.items() <= job.tags.items()
    assert WORK_LANE.items() <= job.tags.items()
    assert job.tags[EXCLUSIVE_RESOURCE] == "google-sheets-tab-drop"
    assert job.tags["dagster/max_retries"] == "0"
    _ = write_client(monkeypatch, tmp_path)

    assert JOB_NAME in {found.name for found in defs().jobs or []}
