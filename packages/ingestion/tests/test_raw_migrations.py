"""Breaking raw schema migrations: copy-and-swap, crash resume, conflicts, and gates."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import dlt
import pytest
from analytics_client_config import renames_for_source
from dlt.destinations.sql_client import SqlClientBase
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit import migrations as module
from analytics_ingestion.kit.migration_plan import plan_destination
from analytics_ingestion.kit.migrations import (
    MigrationConflictError,
    PendingMigrationError,
    migrate_destination,
    require_migrated,
)
from analytics_ingestion.kit.partitioned import stoppable_load
from analytics_ingestion.kit.windowed import Table, WindowedSource, load
from tests.test_kit_coverage import duckdb as duckdb_pipeline
from tests.test_kit_coverage import ducklake

START = datetime(2026, 11, 30, tzinfo=UTC)
END = datetime(2026, 12, 1, tzinfo=UTC)
SHOPIFY_RENAME = renames_for_source("shopify_orders")


def _rows(pipeline: Pipeline, sql: str) -> list[tuple[object, ...]]:
    with pipeline.sql_client() as client:
        found: Sequence[Sequence[object]] | None = client.execute_sql(sql)
    return [tuple(row) for row in found or []]


def _schemata(pipeline: Pipeline) -> set[str]:
    rows = _rows(
        pipeline,
        "select schema_name from information_schema.schemata "
        "where catalog_name = current_database()",
    )
    return {str(row[0]).lower() for row in rows}


def _pipeline_for(
    warehouse: Callable[[Path], Pipeline], root: Path, dataset: str
) -> Pipeline:
    base = warehouse(root)
    return dlt.pipeline(
        f"test_{dataset}",
        pipelines_dir=str(root / f"state_{dataset}"),
        destination=base.destination,
        dataset_name=dataset,
    )


def _seed_legacy(
    warehouse: Callable[[Path], Pipeline],
    root: Path,
    dataset: str = "shopify_orders_raw",
) -> Pipeline:
    pipeline = _pipeline_for(warehouse, root, dataset)
    _ = pipeline.run(
        dlt.resource(
            [{"id": 1, "total": 10}, {"id": 2, "total": 20}],
            name="orders",
            write_disposition="merge",
            primary_key="id",
        )
    )
    _ = pipeline.run(dlt.resource([{"id": 100, "order_id": 1}], name="refunds"))
    return pipeline


def _ledger(pipeline: Pipeline) -> list[tuple[str, str, str]]:
    rows = _rows(
        pipeline,
        "select migration_id, source, status from pipelines.raw_migrations "
        "order by recorded_at, status",
    )
    return [(str(m), str(s), str(st)) for m, s, st in rows]


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_migration_copies_all_tables_verifies_counts_and_is_idempotent(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    pipeline = _seed_legacy(warehouse, tmp_path)

    migrated = migrate_destination(pipeline.destination, SHOPIFY_RENAME)

    assert len(migrated) == 1
    assert migrated[0].old_schema == "shopify_orders_raw"
    assert migrated[0].new_schema == "raw_shopify_orders"
    assert {"orders", "refunds", "_dlt_loads", "_dlt_version"} <= set(
        migrated[0].tables_copied
    )
    assert "shopify_orders_raw" not in _schemata(pipeline)
    assert "raw_shopify_orders" in _schemata(pipeline)
    assert _rows(
        pipeline, "select id, total from raw_shopify_orders.orders order by id"
    ) == [(1, 10), (2, 20)]
    not_null = _rows(
        pipeline,
        "select column_name, is_nullable from duckdb_columns() "
        "where database_name = current_database() "
        "and schema_name = 'raw_shopify_orders' and table_name = 'orders' "
        "order by column_index",
    )
    assert [(str(name), bool(nullable)) for name, nullable in not_null] == [
        ("id", False),
        ("total", True),
        ("_dlt_load_id", False),
        ("_dlt_id", False),
    ]
    assert _ledger(pipeline) == [
        ("0001_unify_raw_schema_names", "shopify_orders", "started"),
        ("0001_unify_raw_schema_names", "shopify_orders", "completed"),
    ]
    assert migrate_destination(pipeline.destination, SHOPIFY_RENAME) == []


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_subsequent_windowed_load_merges_on_migrated_tables(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    legacy = _seed_legacy(warehouse, tmp_path)
    _ = migrate_destination(legacy.destination, SHOPIFY_RENAME)
    target_pipe = _pipeline_for(warehouse, tmp_path, "raw_shopify_orders")

    def read(_env: Mapping[str, str], _s: datetime, _e: datetime) -> DltSource:
        res = dlt.resource(
            [{"id": 2, "total": 25}, {"id": 3, "total": 30}],
            name="orders",
            write_disposition="merge",
            primary_key="id",
        )
        return DltSource.from_data(
            dlt.Schema("shopify_orders"), "shopify_orders", [res]
        )

    source = WindowedSource(
        "shopify_orders",
        (Table("orders", ("id",), None, "Orders."),),
        lambda _env: target_pipe,
        read,
    )
    _ = load(source, {}, (START, END))

    assert _rows(
        target_pipe, "select id, total from raw_shopify_orders.orders order by id"
    ) == [(1, 10), (2, 25), (3, 30)]


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_interrupted_migration_resumes_safely_on_retry(
    tmp_path: Path,
    warehouse: Callable[[Path], Pipeline],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pipeline = _seed_legacy(warehouse, tmp_path)
    original = module.copy_table
    seen: list[str] = []

    def fail_second(
        client: SqlClientBase[object], old_schema: str, new_schema: str, table: str
    ) -> None:
        seen.append(table)
        if len(seen) == 2:
            raise RuntimeError("simulated crash")
        original(client, old_schema, new_schema, table)

    monkeypatch.setattr(module, "copy_table", fail_second)
    with pytest.raises(RuntimeError, match="simulated crash"):
        _ = migrate_destination(pipeline.destination, SHOPIFY_RENAME)

    assert "shopify_orders_raw" in _schemata(pipeline)
    assert "raw_shopify_orders" in _schemata(pipeline)
    assert _ledger(pipeline) == [
        ("0001_unify_raw_schema_names", "shopify_orders", "started")
    ]

    monkeypatch.undo()
    resumed = migrate_destination(pipeline.destination, SHOPIFY_RENAME)

    assert len(resumed) == 1
    assert "shopify_orders_raw" not in _schemata(pipeline)
    assert _rows(
        pipeline, "select id, total from raw_shopify_orders.orders order by id"
    ) == [(1, 10), (2, 20)]
    not_null = _rows(
        pipeline,
        "select column_name, is_nullable from duckdb_columns() "
        "where database_name = current_database() "
        "and schema_name = 'raw_shopify_orders' and table_name = 'orders' "
        "order by column_index",
    )
    assert [(str(name), bool(nullable)) for name, nullable in not_null] == [
        ("id", False),
        ("total", True),
        ("_dlt_load_id", False),
        ("_dlt_id", False),
    ]
    assert _ledger(pipeline)[-1][2] == "completed"


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_dual_schema_conflict_without_started_ledger_fails_fast(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    legacy = _seed_legacy(warehouse, tmp_path, "shopify_orders_raw")
    _ = _seed_legacy(warehouse, tmp_path, "raw_shopify_orders")

    with pytest.raises(MigrationConflictError, match="shopify_orders_raw"):
        _ = migrate_destination(legacy.destination, SHOPIFY_RENAME)

    assert "shopify_orders_raw" in _schemata(legacy)
    assert "raw_shopify_orders" in _schemata(legacy)


def _newer_order(pipeline: Pipeline) -> None:
    """A load by the release that renamed the schema: one order, one new column."""
    _ = pipeline.run(
        dlt.resource(
            [{"id": 3, "total": 30, "note": "new"}],
            name="orders",
            write_disposition="merge",
            primary_key="id",
        )
    )


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_keeping_the_legacy_copy_replaces_the_current_schema_and_loads_resume(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    legacy = _seed_legacy(warehouse, tmp_path, "shopify_orders_raw")
    current = _pipeline_for(warehouse, tmp_path, "raw_shopify_orders")
    _newer_order(current)

    [migrated] = migrate_destination(
        legacy.destination, SHOPIFY_RENAME, replace_current=True
    )

    assert migrated.replaced["orders"] == 1
    assert "shopify_orders_raw" not in _schemata(legacy)
    assert _rows(legacy, "select id from raw_shopify_orders.orders order by id") == [
        (1,),
        (2,),
    ]
    # The source's next load, with the state its loads under the current name
    # left, lands on the migrated tables.
    _newer_order(current)
    assert _rows(
        legacy, "select id, note from raw_shopify_orders.orders order by id"
    ) == [(1, None), (2, None), (3, "new")]
    assert (
        migrate_destination(legacy.destination, SHOPIFY_RENAME, replace_current=True)
        == []
    )


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_keeping_the_legacy_copy_leaves_an_interrupted_migration_to_resume(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    pipeline = _seed_legacy(warehouse, tmp_path)
    with pipeline.sql_client() as client:
        module.append_ledger(client, SHOPIFY_RENAME[0], "started")
        _ = client.execute_sql("CREATE SCHEMA raw_shopify_orders")
        module.copy_table(client, "shopify_orders_raw", "raw_shopify_orders", "orders")

    [migrated] = migrate_destination(
        pipeline.destination, SHOPIFY_RENAME, replace_current=True
    )

    assert migrated.replaced == {}
    assert _rows(pipeline, "select count(*) from raw_shopify_orders.orders") == [(2,)]


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_a_plan_says_what_a_migration_would_do_and_changes_nothing(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    legacy = _seed_legacy(warehouse, tmp_path, "shopify_orders_raw")

    [plan] = plan_destination(legacy.destination, SHOPIFY_RENAME)

    assert (plan.action, plan.reason) == ("migrate", None)
    assert (plan.legacy_rows["orders"], plan.legacy_rows["refunds"]) == (2, 1)
    assert plan.current_rows == {}

    _newer_order(_pipeline_for(warehouse, tmp_path, "raw_shopify_orders"))
    [plan] = plan_destination(legacy.destination, SHOPIFY_RENAME)

    assert plan.action == "conflict"
    assert "shopify_orders_raw" in (plan.reason or "")
    assert (plan.legacy_rows["orders"], plan.current_rows["orders"]) == (2, 1)
    assert {"shopify_orders_raw", "raw_shopify_orders"} <= _schemata(legacy)
    assert "pipelines" not in _schemata(legacy)

    _ = migrate_destination(legacy.destination, SHOPIFY_RENAME, replace_current=True)
    [plan] = plan_destination(legacy.destination, SHOPIFY_RENAME)

    assert (plan.action, plan.legacy_rows) == ("none", {})


def test_a_plan_says_why_a_migration_would_refuse(tmp_path: Path) -> None:
    pipeline = _seed_legacy(duckdb_pipeline, tmp_path)
    with pipeline.sql_client() as client:
        _ = client.execute_sql(
            "CREATE VIEW shopify_orders_raw.recent AS "
            "SELECT * FROM shopify_orders_raw.orders"
        )

    [plan] = plan_destination(pipeline.destination, SHOPIFY_RENAME)

    assert plan.action == "refuse"
    assert "recent" in (plan.reason or "")


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_non_base_table_in_legacy_schema_is_refused(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    pipeline = _seed_legacy(warehouse, tmp_path)
    with pipeline.sql_client() as client:
        _ = client.execute_sql(
            "create view shopify_orders_raw.v_orders as "
            "select * from shopify_orders_raw.orders"
        )

    with pytest.raises(MigrationConflictError, match="v_orders"):
        _ = migrate_destination(pipeline.destination, SHOPIFY_RENAME)


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_require_migrated_blocks_load_before_read_and_stoppable_disables_retries(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    pipeline = _seed_legacy(warehouse, tmp_path)
    target_pipe = _pipeline_for(warehouse, tmp_path, "raw_shopify_orders")
    read_called = False

    def read(_env: Mapping[str, str], _s: datetime, _e: datetime) -> DltSource:
        nonlocal read_called
        read_called = True
        return DltSource.from_data(dlt.Schema("s"), "s", [])

    source = WindowedSource(
        "shopify_orders",
        (Table("orders", ("id",), None, "Orders."),),
        lambda _env: target_pipe,
        read,
    )
    with pytest.raises(PendingMigrationError, match="raw_upgrade"):
        require_migrated(target_pipe, "shopify_orders", SHOPIFY_RENAME)
    with pytest.raises(dg.Failure) as failure:
        _ = stoppable_load(source, (START, END), ["orders"])

    assert not read_called
    assert failure.value.allow_retries is False
    _ = migrate_destination(pipeline.destination, SHOPIFY_RENAME)
    require_migrated(target_pipe, "shopify_orders", SHOPIFY_RENAME)


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_interrupted_cutover_finalizes_started_ledger_receipt_on_retry(
    tmp_path: Path,
    warehouse: Callable[[Path], Pipeline],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pipeline = _seed_legacy(warehouse, tmp_path)
    original = module.copy_table
    seen: list[str] = []

    def fail_second(
        client: SqlClientBase[object], old_schema: str, new_schema: str, table: str
    ) -> None:
        seen.append(table)
        if len(seen) == 2:
            raise RuntimeError("crash after drop simulation")
        original(client, old_schema, new_schema, table)

    monkeypatch.setattr(module, "copy_table", fail_second)
    with pytest.raises(RuntimeError, match="crash after drop simulation"):
        _ = migrate_destination(pipeline.destination, SHOPIFY_RENAME)
    monkeypatch.undo()

    with pipeline.sql_client() as client:
        _ = client.execute_sql("drop schema shopify_orders_raw cascade")

    resumed = migrate_destination(pipeline.destination, SHOPIFY_RENAME)

    assert len(resumed) == 1
    assert resumed[0].new_schema == "raw_shopify_orders"
    assert _ledger(pipeline) == [
        ("0001_unify_raw_schema_names", "shopify_orders", "started"),
        ("0001_unify_raw_schema_names", "shopify_orders", "completed"),
    ]
    assert migrate_destination(pipeline.destination, SHOPIFY_RENAME) == []


def test_migration_refuses_schema_with_sequence(tmp_path: Path) -> None:
    pipeline = _seed_legacy(duckdb_pipeline, tmp_path)
    with pipeline.sql_client() as client:
        _ = client.execute_sql("create sequence shopify_orders_raw.raw_ids start 42")

    with pytest.raises(MigrationConflictError, match="raw_ids"):
        _ = migrate_destination(pipeline.destination, SHOPIFY_RENAME)

    assert "shopify_orders_raw" in _schemata(pipeline)
    assert _rows(
        pipeline,
        "select sequence_name from duckdb_sequences() "
        "where database_name = current_database() "
        "and schema_name = 'shopify_orders_raw'",
    ) == [("raw_ids",)]


def test_migration_preserves_duckdb_constraints_and_refuses_foreign_keys(
    tmp_path: Path,
) -> None:
    pipeline = _pipeline_for(duckdb_pipeline, tmp_path, "shopify_orders_raw")
    with pipeline.sql_client() as client:
        _ = client.execute_sql("create schema if not exists shopify_orders_raw")
        _ = client.execute_sql(
            "create table shopify_orders_raw.items ("
            "id integer primary key, "
            "code varchar not null default 'x', "
            "sku integer unique, "
            "check (sku > 0))"
        )
        _ = client.execute_sql(
            "insert into shopify_orders_raw.items values (1, 'a', 5)"
        )
        expected_constraints = sorted(
            _rows(
                pipeline,
                "select constraint_type, constraint_text from duckdb_constraints() "
                "where database_name = current_database() "
                "and schema_name = 'shopify_orders_raw' and table_name = 'items'",
            )
        )

    _ = migrate_destination(pipeline.destination, SHOPIFY_RENAME)

    migrated_constraints = sorted(
        _rows(
            pipeline,
            "select constraint_type, constraint_text from duckdb_constraints() "
            "where database_name = current_database() "
            "and schema_name = 'raw_shopify_orders' and table_name = 'items'",
        )
    )
    assert migrated_constraints == expected_constraints
    assert _rows(pipeline, "select id, code, sku from raw_shopify_orders.items") == [
        (1, "a", 5)
    ]

    fk_pipe = _pipeline_for(duckdb_pipeline, tmp_path / "fk", "shopify_orders_raw")
    with fk_pipe.sql_client() as client:
        _ = client.execute_sql("create schema if not exists shopify_orders_raw")
        _ = client.execute_sql(
            "create table shopify_orders_raw.parents (id integer primary key)"
        )
        _ = client.execute_sql(
            "create table shopify_orders_raw.children ("
            "id integer primary key, "
            "parent_id integer references shopify_orders_raw.parents(id))"
        )

    with pytest.raises(MigrationConflictError, match="FOREIGN KEY"):
        _ = migrate_destination(fk_pipe.destination, SHOPIFY_RENAME)
    assert "shopify_orders_raw" in _schemata(fk_pipe)
