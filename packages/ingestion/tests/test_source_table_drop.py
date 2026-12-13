"""The job that deletes one table a connection no longer lists (ADR 0071),
against the offline Sheets and BigQuery fakes and the local DuckDB target."""

from dataclasses import replace
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config import SqlSnapshot
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, STARTABLE, WORK_LANE
from analytics_client_config.sources.google_sheets import SheetTab

from analytics_ingestion.definitions import defs
from analytics_ingestion.defs.source_table_drop import JOB_NAME, METADATA, job
from analytics_ingestion.google_sheets import source
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.windowed import load
from analytics_ingestion.kit.windowed import pipeline as windowed_pipeline
from analytics_ingestion.source_data import migrate_source
from tests import bigquery_fakes
from tests.bigquery_fakes import FakeBigQuery
from tests.client_files import write_client
from tests.conftest import ThrottledAdapter
from tests.dagster_runs import report
from tests.duckdb_reads import raw_file, raw_rows
from tests.google_sheets_fakes import (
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
      tables:
        products: {spreadsheet_id: sheet-1, tab_id: 0}
    d:
      tables:
        products: {spreadsheet_id: sheet-3, tab_id: 5}
  veracore:
    b: {history_start: 2026-01-01}
"""
PRICES_TABLE = "google_sheets.c.prices"
# What client.yaml lists once orders is taken out of BigQuery's goodday.
GOODDAY = """\
sources:
  bigquery:
    goodday:
      project: source-project
      dataset: merchant_fixture
      billing_project: billing-project
      location: US
      history_start: 2026-01-01
      tables:
        inventory_by_item:
"""
TABLES = (
    "select table_name from information_schema.tables "
    "where table_schema = 'raw_google_sheets_c' "
    "and table_name not like '_dlt%' order by 1"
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


def settings(table: str) -> dict[str, object]:
    return {"ops": {"drop_source_table": {"config": {"table": table}}}}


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
            run_config=settings(PRICES_TABLE), instance=instance
        )

        assert report(result) == {
            "source": "google_sheets.c",
            "dataset": "raw_google_sheets_c",
            "table": "prices",
            "dropped": ["prices"],
            "assets": ["raw/google_sheets/c/prices"],
        }
        assert set(report(result)) == set(METADATA)
        left = {"/".join(key.path) for key in instance.get_asset_keys()}
        assert left == {kept, "raw/google_sheets/d/products"}

    assert rows(tmp_path, TABLES, "c") == [("products",)]
    assert rows(
        tmp_path, "select sku from raw_google_sheets_c.products order by 1", "c"
    ) == [
        ("A-1",),
        ("B-2",),
    ]
    assert rows(tmp_path, "select sku from raw_google_sheets_d.products", "d") == [
        ("Z-9",)
    ]


@pytest.mark.parametrize("reload_products", ["none", "current", "before_fix"])
@pytest.mark.usefixtures("schema_renames")
def test_drop_after_migration_deletes_a_table_that_never_reloaded(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    monkeypatch: pytest.MonkeyPatch,
    reload_products: str,
) -> None:
    _ = FakeSheets(tabs()).install(throttled_adapter, monkeypatch)
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)

    sheets = source.GOOGLE_SHEETS.connection("c")
    # As release 1.x wrote it, before the connection's schema was renamed.
    _ = (
        target(env, "c")
        .pipeline("c", "raw_c")
        .run(source.read(env, sheets, (PRODUCTS, PRICES), WINDOW[1].date()))
    )
    env["ANALYTICS_CLIENT_CONFIG"] = str(write_client(monkeypatch, tmp_path, AFTER))
    [migration] = migrate_source(env, "google_sheets.c")
    assert "prices" in migration.tables_copied
    current = source.snapshot("c", (PRODUCTS,), ZONE)
    if reload_products == "current":
        _ = load(current, env, WINDOW)
    elif reload_products == "before_fix":
        # Older releases ran the new pipeline without restoring the migrated schema.
        pipeline = windowed_pipeline(current.name, env)
        _ = pipeline.run(source.read(env, sheets, (PRODUCTS,), WINDOW[1].date()))
        assert pipeline.default_schema.data_table_names() == ["products"]

    result = report(job.execute_in_process(run_config=settings(PRICES_TABLE)))

    assert result["dropped"] == ["prices"]
    assert rows(tmp_path, TABLES, "c") == [("products",)]
    if reload_products == "before_fix":
        # The migration is not permanent authorization to delete this name.
        with windowed_pipeline(current.name, env).sql_client() as client:
            _ = client.execute_sql("create table raw_google_sheets_c.prices (id int)")
        with pytest.raises(
            dg.Failure, match="prices exists but is not in the dlt schema"
        ):
            _ = job.execute_in_process(run_config=settings(PRICES_TABLE))
        assert rows(tmp_path, TABLES, "c") == [("prices",), ("products",)]


def test_a_drop_run_again_finds_nothing(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = loaded(tmp_path, throttled_adapter, monkeypatch)
    first = report(job.execute_in_process(run_config=settings(PRICES_TABLE)))
    assert first["dropped"] == ["prices"]

    again = report(job.execute_in_process(run_config=settings(PRICES_TABLE)))

    assert (again["dropped"], again["assets"]) == ([], [])
    assert rows(tmp_path, TABLES, "c") == [("products",)]


def test_a_drop_refuses_a_table_that_dlt_does_not_own(
    taken_out: dict[str, str], tmp_path: Path
) -> None:
    pipeline = windowed_pipeline("google_sheets.c", taken_out)
    with pipeline.sql_client() as client:
        _ = client.execute_sql("create table raw_google_sheets_c.prices_keys (id int)")

    with pytest.raises(dg.Failure, match="prices_keys.*not in the dlt schema"):
        _ = job.execute_in_process(run_config=settings(f"{PRICES_TABLE}_keys"))

    # The suffix does not make the unowned table part of the prices drop.
    found = report(job.execute_in_process(run_config=settings(PRICES_TABLE)))
    assert found["dropped"] == ["prices"]
    assert rows(tmp_path, TABLES, "c") == [("prices_keys",), ("products",)]


def test_a_tab_of_a_connection_never_loaded_has_nothing_to_drop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name, value in environment(tmp_path).items():
        monkeypatch.setenv(name, value)
    _ = write_client(monkeypatch, tmp_path, AFTER)

    found = report(job.execute_in_process(run_config=settings(PRICES_TABLE)))

    assert found["dropped"] == []
    # Looking made no warehouse file.
    assert not (raw_file(tmp_path, "google_sheets.c")).exists()


@pytest.mark.parametrize(
    ("table", "reason"),
    [
        ("prices", "is not a table's name"),
        ("c.prices", "is not a table's name"),
        ("google_sheets.c.prices.x", "is not a table's name"),
        ("google_sheets.raw_c.prices; drop table x", "is not a table's name"),
        ('google_sheets.c."prices"', "is not a table's name"),
        ("google_sheets.C.prices", "is not a table's name"),
        ("google_sheets.c.", "is not a table's name"),
        ("google_sheets.zzz.prices", "client.yaml lists no google_sheets.zzz"),
        # A connection is named with its source.
        ("bigquery.c.prices", "client.yaml lists no bigquery.c"),
        # A source whose connections list no tables has none to drop.
        ("veracore.b.orders", "veracore lists no tables in client.yaml"),
        ("klaviyo.b.orders", "klaviyo lists no tables in client.yaml"),
        (
            "google_sheets.c.products",
            "client.yaml still lists google_sheets.c.products",
        ),
    ],
)
@pytest.mark.usefixtures("taken_out")
def test_a_drop_refuses_what_is_not_a_table_taken_out(
    tmp_path: Path, table: str, reason: str
) -> None:
    with pytest.raises(dg.Failure, match=reason):
        _ = job.execute_in_process(run_config=settings(table))

    assert rows(tmp_path, TABLES, "c") == [("prices",), ("products",)]


@pytest.mark.usefixtures("taken_out")
@pytest.mark.parametrize(
    ("status", "tagged", "drops"),
    [
        (dg.DagsterRunStatus.STARTED, True, False),
        # Started without the tag, the drop took it after the queue let a load go.
        (dg.DagsterRunStatus.NOT_STARTED, False, False),
        (dg.DagsterRunStatus.NOT_STARTED, True, True),
    ],
)
def test_a_drop_holds_its_connection_against_its_loads(
    tmp_path: Path, status: dg.DagsterRunStatus, tagged: bool, drops: bool
) -> None:
    with dg.instance_for_test() as instance:
        for run_id, resource, state in (
            ("other", "google-sheets-d", dg.DagsterRunStatus.STARTED),
            ("same", "google-sheets-c", status),
        ):
            tags = {EXCLUSIVE_RESOURCE: resource}
            _ = instance.add_run(dg.DagsterRun("load", run_id, status=state, tags=tags))
        result = job.execute_in_process(
            run_config=settings(PRICES_TABLE),
            instance=instance,
            tags={EXCLUSIVE_RESOURCE: "google-sheets-c"} if tagged else {},
            raise_on_error=False,
        )
        held = instance.get_run_by_id(result.run_id)

    failure = result.failure_data_for_node("drop_source_table")
    assert (failure is None) is drops
    assert failure is None or "(run same)" in str(failure.error)
    assert held is not None and held.tags[EXCLUSIVE_RESOURCE] == "google-sheets-c"
    left = [("products",)] if drops else [("prices",), ("products",)]
    assert rows(tmp_path, TABLES, "c") == left


@pytest.mark.parametrize("daily", [False, True])
def test_a_tab_listed_again_under_a_dropped_name_starts_from_nothing(
    tmp_path: Path, taken_out: dict[str, str], daily: bool
) -> None:
    env = taken_out
    assert report(job.execute_in_process(run_config=settings(PRICES_TABLE)))["dropped"]

    # Another tab, with other columns, takes the name.
    again = SheetTab("prices", "sheet-3", 5, daily_snapshots=daily)
    _ = load(source.snapshot("c", (PRODUCTS, again), ZONE), env, WINDOW)

    columns = rows(
        tmp_path,
        "select column_name from information_schema.columns "
        "where table_schema = 'raw_google_sheets_c' and table_name = 'prices' "
        "and column_name not like '_dlt%' order by 1",
        "c",
    )
    assert columns == ([("_snapshot_date",), ("sku",)] if daily else [("sku",)])
    assert rows(tmp_path, "select sku from raw_google_sheets_c.prices", "c") == [
        ("Z-9",)
    ]
    assert rows(tmp_path, "select count(*) from raw_google_sheets_c.products", "c") == [
        (2,)
    ]


def test_a_windowed_table_goes_with_the_listing_of_its_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = FakeBigQuery(tmp_path).install(monkeypatch)
    fake.run(
        "insert into inventory_by_item values (1, 5)",
        "insert into orders values (1, 'open', '2026-01-01 12:00:00')",
    )
    env = bigquery_fakes.environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    _ = load(bigquery_fakes.goodday(), env, WINDOW)
    _ = write_client(monkeypatch, tmp_path, GOODDAY)
    raw = (
        "select table_name from information_schema.tables where "
        "table_schema = 'raw_bigquery_goodday' "
        "and table_name not like '_dlt%' order by 1"
    )
    db = bigquery_fakes.raw_file(tmp_path)
    assert raw_rows(db, raw) == [
        ("inventory_by_item",),
        ("orders",),
        ("orders_keys",),
    ]
    keys = "raw/bigquery/goodday/orders_keys"
    with dg.instance_for_test() as instance:
        for key in ("raw/bigquery/goodday/orders", keys):
            instance.report_runless_asset_event(
                dg.AssetMaterialization(dg.AssetKey(key.split("/")))
            )

        found = report(
            job.execute_in_process(
                run_config=settings("bigquery.goodday.orders"), instance=instance
            )
        )

    assert found == {
        "source": "bigquery.goodday",
        "dataset": "raw_bigquery_goodday",
        "table": "orders",
        "dropped": ["orders", "orders_keys"],
        "assets": ["raw/bigquery/goodday/orders", keys],
    }
    assert raw_rows(db, raw) == [("inventory_by_item",)]
    assert raw_rows(
        db, "select item_id from raw_bigquery_goodday.inventory_by_item"
    ) == [(1,)]


def test_a_listed_table_named_like_a_dropped_tables_keys_stays(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``orders_keys`` here is a snapshot table client.yaml lists by that
    name, not the listing of orders' keys."""
    fake = FakeBigQuery(tmp_path).install(monkeypatch)
    fake.run(
        "create table orders_keys (order_id integer)",
        "insert into orders_keys values (7)",
        "insert into orders values (1, 'open', '2026-01-01 12:00:00')",
    )
    env = bigquery_fakes.environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    tables = {"orders": SqlSnapshot(), "orders_keys": SqlSnapshot()}
    both = replace(bigquery_fakes.CONNECTION, tables=tables)
    _ = load(bigquery_fakes.goodday(both), env, WINDOW)
    listed = GOODDAY.replace("inventory_by_item:", "orders_keys:")
    _ = write_client(monkeypatch, tmp_path, listed)

    found = report(
        job.execute_in_process(run_config=settings("bigquery.goodday.orders"))
    )

    assert found["dropped"] == ["orders"]
    assert raw_rows(
        bigquery_fakes.raw_file(tmp_path),
        "select order_id from raw_bigquery_goodday.orders_keys",
    ) == [(7,)]


def test_an_unlisted_table_named_like_a_dropped_tables_keys_stays(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``prices_keys`` here was a tab of its own, taken out with prices. It
    lists nobody's keys, so it goes only when it is named."""
    found = tabs() | {("sheet-4", 2): FakeTab("Keys", [["Key"], ["k-1"]])}
    _ = FakeSheets(found).install(throttled_adapter, monkeypatch)
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    keys = SheetTab("prices_keys", "sheet-4", 2)
    _ = load(source.snapshot("c", (PRODUCTS, PRICES, keys), ZONE), env, WINDOW)
    _ = write_client(monkeypatch, tmp_path, AFTER)
    with dg.instance_for_test() as instance:
        instance.report_runless_asset_event(
            dg.AssetMaterialization(
                dg.AssetKey(["raw", "google_sheets", "c", "prices_keys"])
            )
        )

        first = report(
            job.execute_in_process(run_config=settings(PRICES_TABLE), instance=instance)
        )
        assert first["dropped"] == ["prices"]
        assert first["assets"] == []
        assert rows(tmp_path, TABLES, "c") == [("prices_keys",), ("products",)]
        assert rows(
            tmp_path, "select key from raw_google_sheets_c.prices_keys", "c"
        ) == [("k-1",)]

        second = report(
            job.execute_in_process(
                run_config=settings(f"{PRICES_TABLE}_keys"), instance=instance
            )
        )
    assert second["dropped"] == ["prices_keys"]
    assert second["assets"] == ["raw/google_sheets/c/prices_keys"]
    assert rows(tmp_path, TABLES, "c") == [("products",)]


def test_a_drop_takes_a_table_name_as_long_as_client_yaml_does(
    taken_out: dict[str, str],
) -> None:
    del taken_out
    long = "t" * 120

    found = report(
        job.execute_in_process(run_config=settings(f"google_sheets.c.{long}"))
    )

    assert found["table"] == long
    assert found["dropped"] == []


def test_the_job_is_startable_serialized_and_defined_without_the_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert STARTABLE.items() <= job.tags.items()
    assert WORK_LANE.items() <= job.tags.items()
    # Each run holds its connection's resource (kit.dagster.hold).
    assert EXCLUSIVE_RESOURCE not in job.tags
    assert job.tags["dagster/max_retries"] == "0"
    _ = write_client(monkeypatch, tmp_path)

    assert JOB_NAME in {found.name for found in defs().jobs or []}
