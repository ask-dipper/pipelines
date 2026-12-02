"""Breaking raw schema migrations: copy-and-swap, crash resume, conflicts, and gates."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import dlt
import pytest
from analytics_client_config import SchemaRename, renames_for_source
from dlt.destinations.sql_client import SqlClientBase
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit import migrations as module
from analytics_ingestion.kit.migrations import (
    MigrationConflictError,
    PendingMigrationError,
    check_target_migrated,
    migrate_destination,
    migrate_target,
    require_migrated,
    snowflake_rename_sql,
)
from analytics_ingestion.kit.partitioned import stoppable_load
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.windowed import Table, WindowedSource, load
from tests.source_environment import write_environment
from tests.test_kit_coverage import duckdb as duckdb_pipeline
from tests.test_kit_coverage import ducklake

START = datetime(2026, 11, 30, tzinfo=UTC)
END = datetime(2026, 12, 1, tzinfo=UTC)
SHOPIFY_RENAME = renames_for_source("shopify_orders")
VERACORE_RENAME = renames_for_source("veracore.oms")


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
    with pytest.raises(PendingMigrationError, match="raw_migrations_run"):
        require_migrated(target_pipe, "shopify_orders", SHOPIFY_RENAME)
    with pytest.raises(dg.Failure) as failure:
        _ = stoppable_load(source, (START, END), ["orders"])

    assert not read_called
    assert failure.value.allow_retries is False
    _ = migrate_destination(pipeline.destination, SHOPIFY_RENAME)
    require_migrated(target_pipe, "shopify_orders", SHOPIFY_RENAME)


def _local_env(root: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    body = "sources:\n  veracore:\n    oms:\n      history_start: 2026-01-01\n"
    env = write_environment(monkeypatch, root, body)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    return env


def _seed_local_legacy(env: Mapping[str, str]) -> Path:
    old_where = target(env, "oms")
    pipeline = old_where.source_pipeline("raw_oms")
    _ = pipeline.run(dlt.resource([{"id": 1}], name="orders"))
    return old_where.duckdb_path


def test_local_duckdb_file_migration_moves_and_cleans_up_legacy_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _local_env(tmp_path, monkeypatch)
    old_db = _seed_local_legacy(env)
    new_where = target(env, "veracore_oms")

    with pytest.raises(PendingMigrationError, match="oms.duckdb"):
        check_target_migrated(env, "veracore.oms", VERACORE_RENAME)

    migrated = migrate_target(env, "veracore.oms", VERACORE_RENAME)

    assert len(migrated) == 1
    assert not old_db.exists()
    assert new_where.duckdb_path.is_file()
    check_target_migrated(env, "veracore.oms", VERACORE_RENAME)
    assert _rows(
        new_where.source_pipeline("raw_veracore_oms"),
        "select id from raw_veracore_oms.orders",
    ) == [(1,)]


def test_local_duckdb_migration_refuses_pending_load_packages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _local_env(tmp_path, monkeypatch)
    _ = _seed_local_legacy(env)
    old_where = target(env, "oms")
    pending = old_where.source_pipeline("raw_oms")
    _ = pending.extract(dlt.resource([{"id": 2}], name="orders"))

    with pytest.raises(MigrationConflictError, match="pending"):
        _ = migrate_target(env, "veracore.oms", VERACORE_RENAME)


def test_local_duckdb_conflict_and_unloaded_check_behavior(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _local_env(tmp_path, monkeypatch)
    new_where = target(env, "veracore_oms")
    check_target_migrated(env, "veracore.oms", VERACORE_RENAME)
    assert not new_where.duckdb_path.exists()

    old_db = _seed_local_legacy(env)
    _ = new_where.source_pipeline("raw_veracore_oms").run(
        dlt.resource([{"id": 9}], name="orders")
    )
    with pytest.raises(MigrationConflictError):
        _ = migrate_target(env, "veracore.oms", VERACORE_RENAME)
    assert old_db.is_file()


def test_local_duckdb_migration_resumes_after_mid_copy_crash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _local_env(tmp_path, monkeypatch)
    old_db = _seed_local_legacy(env)
    new_where = target(env, "veracore_oms")
    original = module.copy_table
    seen: list[str] = []

    def fail_second(
        client: SqlClientBase[object], old_schema: str, new_schema: str, table: str
    ) -> None:
        seen.append(table)
        if len(seen) == 2:
            raise RuntimeError("local crash")
        original(client, old_schema, new_schema, table)

    monkeypatch.setattr(module, "copy_table", fail_second)
    with pytest.raises(RuntimeError, match="local crash"):
        _ = migrate_target(env, "veracore.oms", VERACORE_RENAME)

    assert old_db.is_file()
    assert new_where.duckdb_path.is_file()
    monkeypatch.undo()

    resumed = migrate_target(env, "veracore.oms", VERACORE_RENAME)

    assert len(resumed) == 1
    assert not old_db.exists()
    assert _rows(
        new_where.source_pipeline("raw_veracore_oms"),
        "select id from raw_veracore_oms.orders",
    ) == [(1,)]


def test_snowflake_rename_sql_is_built_offline_without_connecting() -> None:
    destination = dlt.destinations.snowflake(
        credentials="snowflake://loader:secret@account/ANALYTICS"
    )
    sql = snowflake_rename_sql(
        destination,
        SchemaRename(
            "0001_unify_raw_schema_names",
            "shopify_orders",
            "shopify_orders_raw",
            "raw_shopify_orders",
        ),
    )
    assert sql == 'ALTER SCHEMA "SHOPIFY_ORDERS_RAW" RENAME TO "RAW_SHOPIFY_ORDERS"'
