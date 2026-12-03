"""Local DuckDB file migrations, pending-package guards, and Snowflake DDL."""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path

import dlt
import duckdb
import pytest
from analytics_client_config import SchemaRename, renames_for_source
from dlt.destinations.sql_client import SqlClientBase

from analytics_ingestion.kit import migration_files as files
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
from analytics_ingestion.kit.runtime import target
from tests.duckdb_reads import raw_rows
from tests.source_environment import write_environment
from tests.test_kit import ducklake as remote_ducklake_env

SHOPIFY_RENAME = renames_for_source("shopify_orders")
VERACORE_RENAME = renames_for_source("veracore.oms")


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
    assert raw_rows(
        new_where.duckdb_path, "select id from raw_veracore_oms.orders"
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


def test_keeping_the_legacy_file_replaces_the_current_one_only_once_copied(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _local_env(tmp_path, monkeypatch)
    old_db = _seed_local_legacy(env)
    new_where = target(env, "veracore_oms")
    _ = new_where.source_pipeline("raw_veracore_oms").run(
        dlt.resource([{"id": 9}], name="orders")
    )
    current = "select id from raw_veracore_oms.orders"

    def fail(*_: object) -> None:
        raise RuntimeError("copy crash")

    monkeypatch.setattr(files, "_record_file_digest", fail)
    with pytest.raises(RuntimeError, match="copy crash"):
        _ = migrate_target(env, "veracore.oms", VERACORE_RENAME, replace_current=True)

    assert old_db.is_file()
    assert raw_rows(new_where.duckdb_path, current) == [(9,)]
    monkeypatch.undo()

    # The copy is migrated before the swap, so a table that passes every
    # check and still can't be copied leaves the current file alone.
    with duckdb.connect(str(old_db)) as con:
        _ = con.execute("create table raw_oms.sums (id int, twice as (id * 2))")
    with pytest.raises(Exception, match="DEFAULT"):
        _ = migrate_target(env, "veracore.oms", VERACORE_RENAME, replace_current=True)
    assert raw_rows(new_where.duckdb_path, current) == [(9,)]
    with duckdb.connect(str(old_db)) as con:
        _ = con.execute("drop table raw_oms.sums")

    [migrated] = migrate_target(
        env, "veracore.oms", VERACORE_RENAME, replace_current=True
    )

    assert migrated.new_schema == "raw_veracore_oms"
    assert not old_db.exists()
    assert raw_rows(new_where.duckdb_path, current) == [(1,)]


def test_a_legacy_file_without_its_schema_replaces_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _local_env(tmp_path, monkeypatch)
    new_where = target(env, "veracore_oms")
    _ = new_where.source_pipeline("raw_veracore_oms").run(
        dlt.resource([{"id": 9}], name="orders")
    )
    old_db = target(env, "oms").duckdb_path
    old_db.parent.mkdir(parents=True)
    duckdb.connect(str(old_db)).close()

    with pytest.raises(MigrationConflictError, match="raw_oms"):
        _ = migrate_target(env, "veracore.oms", VERACORE_RENAME, replace_current=True)

    assert raw_rows(
        new_where.duckdb_path, "select id from raw_veracore_oms.orders"
    ) == [(9,)]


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
    assert raw_rows(
        new_where.duckdb_path, "select id from raw_veracore_oms.orders"
    ) == [(1,)]


def test_local_duckdb_migration_checkpoints_wal_before_copying(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _local_env(tmp_path, monkeypatch)
    old_db = _seed_local_legacy(env)
    subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import duckdb, os, sys; "
                "c = duckdb.connect(sys.argv[1]); "
                'c.execute("insert into raw_oms.orders (id, _dlt_load_id, _dlt_id) '
                "values (2, 'manual', 'row2')\"); "
                "os._exit(0)"
            ),
            str(old_db),
        ],
        check=True,
    )
    assert old_db.with_suffix(".duckdb.wal").is_file()

    migrated = migrate_target(env, "veracore.oms", VERACORE_RENAME)

    assert len(migrated) == 1
    assert not old_db.exists()
    assert not old_db.with_suffix(".duckdb.wal").exists()
    new_where = target(env, "veracore_oms")
    assert raw_rows(
        new_where.duckdb_path, "select id from raw_veracore_oms.orders order by id"
    ) == [(1,), (2,)]


def test_shopify_migration_and_gates_refuse_pending_legacy_packages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    body = "sources:\n  shopify_orders:\n    history_start: 2026-01-01\n"
    env = write_environment(monkeypatch, tmp_path, body)
    where = target(env, "shopify_orders")
    legacy = where.source_pipeline("shopify_orders_raw")
    _ = legacy.extract(dlt.resource([{"id": 1}], name="orders"))
    assert not where.duckdb_path.exists()

    with pytest.raises(MigrationConflictError, match="pending"):
        _ = migrate_target(env, "shopify_orders", SHOPIFY_RENAME)
    with pytest.raises(PendingMigrationError, match="raw_upgrade"):
        require_migrated(
            where.source_pipeline("raw_shopify_orders"),
            "shopify_orders",
            SHOPIFY_RENAME,
            env,
        )

    _ = legacy.normalize()
    _ = legacy.load()
    assert migrate_target(env, "shopify_orders", SHOPIFY_RENAME)
    canonical = where.source_pipeline("raw_shopify_orders")
    _ = canonical.extract(dlt.resource([{"id": 2}], name="orders"))
    assert migrate_target(env, "shopify_orders", SHOPIFY_RENAME) == []


def test_remote_migration_refuses_pending_legacy_packages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = {
        **remote_ducklake_env(tmp_path),
        "ANALYTICS_INGESTION_STATE_ROOT": str(tmp_path / "state"),
    }
    monkeypatch.setenv("ANALYTICS_CLIENT_CONFIG", env["ANALYTICS_CLIENT_CONFIG"])
    where = target(env, "shopify_orders")
    pending = where.root / "shopify_orders_legacy" / "normalize" / "extracted" / "pkg1"
    pending.mkdir(parents=True)
    _ = (pending.parent.parent.parent / "state.json").write_text(
        '{"dataset_name": "shopify_orders_raw"}'
    )
    _ = (pending / "orders.jsonl").write_text("{}\n")

    with pytest.raises(MigrationConflictError, match="pending"):
        _ = migrate_target(env, "shopify_orders", SHOPIFY_RENAME)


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


def test_local_duckdb_migration_refuses_stale_unverified_target_copy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _local_env(tmp_path, monkeypatch)
    old_db = _seed_local_legacy(env)
    new_where = target(env, "veracore_oms")
    new_where.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    # Create an older copy at the canonical path with no migration file receipt.
    _ = new_where.duckdb_path.write_bytes(old_db.read_bytes())
    with duckdb.connect(str(old_db)) as con:
        _ = con.execute(
            "insert into raw_oms.orders (id, _dlt_load_id, _dlt_id) "
            "values (2, 'newer', 'row2')"
        )

    with pytest.raises(MigrationConflictError, match="receipt"):
        _ = migrate_target(env, "veracore.oms", VERACORE_RENAME)

    assert old_db.is_file()
    assert raw_rows(old_db, "select id from raw_oms.orders order by id") == [(1,), (2,)]


def test_local_duckdb_migration_verifies_receipt_before_post_cutover_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _local_env(tmp_path, monkeypatch)
    old_db = _seed_local_legacy(env)
    new_where = target(env, "veracore_oms")
    original = module.copy_table

    def fail_first(
        _client: SqlClientBase[object], _old_schema: str, _new_schema: str, table: str
    ) -> None:
        raise RuntimeError(f"crash on {table}")

    monkeypatch.setattr(module, "copy_table", fail_first)
    with pytest.raises(RuntimeError, match="crash on"):
        _ = migrate_target(env, "veracore.oms", VERACORE_RENAME)
    monkeypatch.setattr(module, "copy_table", original)

    # Complete the destination cutover while leaving old_db on disk, then mutate
    # old_db: cleanup must refuse to delete the modified legacy file.
    _ = migrate_destination(new_where.destination(), VERACORE_RENAME)
    with duckdb.connect(str(old_db)) as con:
        _ = con.execute(
            "insert into raw_oms.orders (id, _dlt_load_id, _dlt_id) "
            "values (2, 'newer', 'row2')"
        )
    with pytest.raises(MigrationConflictError, match="receipt"):
        _ = migrate_target(env, "veracore.oms", VERACORE_RENAME)
    assert old_db.is_file()
    assert raw_rows(old_db, "select id from raw_oms.orders order by id") == [(1,), (2,)]

    # When old_db matches its recorded receipt after cutover, cleanup succeeds.
    clean_root = tmp_path / "clean"
    clean_root.mkdir()
    clean_env = _local_env(clean_root, monkeypatch)
    clean_old = _seed_local_legacy(clean_env)
    clean_new = target(clean_env, "veracore_oms")
    monkeypatch.setattr(module, "copy_table", fail_first)
    with pytest.raises(RuntimeError, match="crash on"):
        _ = migrate_target(clean_env, "veracore.oms", VERACORE_RENAME)
    monkeypatch.setattr(module, "copy_table", original)
    _ = migrate_destination(clean_new.destination(), VERACORE_RENAME)
    assert clean_old.is_file()

    assert migrate_target(clean_env, "veracore.oms", VERACORE_RENAME) == []
    assert not clean_old.exists()
    assert raw_rows(
        clean_new.duckdb_path, "select id from raw_veracore_oms.orders"
    ) == [(1,)]
