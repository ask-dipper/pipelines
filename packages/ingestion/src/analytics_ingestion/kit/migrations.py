"""Breaking raw schema migrations and fail-fast warehouse gates (ADR 0072).

DuckDB and DuckLake lack ``ALTER SCHEMA ... RENAME`` and ``ALTER TABLE ...
SET SCHEMA``, so migrations on those warehouses copy every base table into the
target schema, verify exact row counts per table, drop the legacy schema, and
record ``'started'`` and ``'completed'`` rows in the append-only
``pipelines.raw_migrations`` ledger so interrupted runs resume safely.
Snowflake renames the schema in place with ``ALTER SCHEMA ... RENAME TO ...``.
"""

from __future__ import annotations

import os
import shutil
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import dlt
from analytics_client_config import SchemaRename
from dlt.common.destination import TDestinationReferenceArg
from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.common.schema import Schema
from dlt.destinations.impl.duckdb.sql_client import DuckDbSqlClient
from dlt.destinations.impl.ducklake.sql_client import DuckLakeSqlClient
from dlt.destinations.impl.snowflake.sql_client import SnowflakeSqlClient
from dlt.destinations.sql_client import SqlClientBase
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.runtime import Target, dataset_name, target, target_name

LEDGER_SCHEMA = "pipelines"
LEDGER_TABLE = "raw_migrations"
COLUMNS: Mapping[str, str] = {
    "migration_id": "varchar",
    "source": "varchar",
    "old_schema": "varchar",
    "new_schema": "varchar",
    "status": "varchar",
    "recorded_at": "timestamp with time zone",
}


class PendingMigrationError(RuntimeError):
    """Raised when an enabled source still has an unmigrated legacy schema."""


class MigrationConflictError(RuntimeError):
    """Raised when migrating would overwrite existing data or lose pending state."""


@dataclass(frozen=True)
class MigrationResult:
    """Summary of one schema migration executed against a warehouse."""

    migration_id: str
    source: str
    old_schema: str
    new_schema: str
    tables_copied: tuple[str, ...]


def _sql_client(
    destination: TDestinationReferenceArg, dataset: str
) -> SqlClientBase[object]:
    return dlt.dataset(destination, dataset, Schema("migrations")).sql_client


def _quote_exact(client: SqlClientBase[object], identifier: str) -> str:
    return client.capabilities.escape_identifier(identifier)


def _quote_folded(client: SqlClientBase[object], identifier: str) -> str:
    folded = client.capabilities.casefold_identifier(identifier)
    return client.capabilities.escape_identifier(folded)


def _qualify_exact(client: SqlClientBase[object], schema: str, table: str) -> str:
    return f"{_quote_exact(client, schema)}.{_quote_exact(client, table)}"


def _schemata(client: SqlClientBase[object]) -> dict[str, str]:
    rows: Sequence[Sequence[object]] | None = client.execute_sql(
        "select schema_name from information_schema.schemata "
        "where catalog_name = current_database()"
    )
    return {str(name).lower(): str(name) for (name,) in rows or []}


def _schema_tables(client: SqlClientBase[object], schema: str) -> list[str]:
    rows: Sequence[Sequence[object]] | None = client.execute_sql(
        "select table_name, table_type from information_schema.tables "
        "where table_catalog = current_database() and table_schema = %s",
        schema,
    )
    found: list[str] = []
    non_tables: list[str] = []
    for name, kind in rows or []:
        if str(kind).upper() != "BASE TABLE":
            non_tables.append(f"{name} ({kind})")
        else:
            found.append(str(name))
    if non_tables:
        listed = ", ".join(sorted(non_tables))
        raise MigrationConflictError(
            f"Schema {schema} contains non-base-table objects: {listed}"
        )
    return sorted(found)


def _ensure_ledger(client: SqlClientBase[object], table: str) -> None:
    declared = ", ".join(f"{name} {kind} not null" for name, kind in COLUMNS.items())
    for statement in (
        f"create schema if not exists {client.fully_qualified_dataset_name()}",
        f"create table if not exists {table} ({declared})",
    ):
        _ = client.execute_sql(statement)


def _append_ledger(
    client: SqlClientBase[object], rename: SchemaRename, status: str
) -> None:
    row = (
        rename.id,
        rename.source,
        rename.old_schema,
        rename.new_schema,
        status,
        datetime.now(UTC),
    )
    with client.with_alternative_dataset_name(LEDGER_SCHEMA):
        table = client.make_qualified_table_name(LEDGER_TABLE)
        columns = ", ".join(COLUMNS)
        insert = f"insert into {table} ({columns}) values (%s, %s, %s, %s, %s, %s)"
        try:
            _ = client.execute_sql(insert, *row)
        except DestinationUndefinedEntity:
            _ensure_ledger(client, table)
            _ = client.execute_sql(insert, *row)


def _latest_status(client: SqlClientBase[object], rename: SchemaRename) -> str | None:
    with client.with_alternative_dataset_name(LEDGER_SCHEMA):
        table = client.make_qualified_table_name(LEDGER_TABLE)
        query = (
            f"select status from {table} "
            "where migration_id = %s and source = %s "
            "order by recorded_at desc, "
            "case when status = 'completed' then 1 else 0 end desc "
            "limit 1"
        )
        try:
            rows: Sequence[Sequence[object]] | None = client.execute_sql(
                query, rename.id, rename.source
            )
        except DestinationUndefinedEntity:
            return None
    if not rows:
        return None
    return str(rows[0][0])


def snowflake_rename_sql(
    destination: TDestinationReferenceArg, rename: SchemaRename
) -> str:
    """Build Snowflake's ``ALTER SCHEMA ... RENAME TO ...`` DDL offline."""
    client = _sql_client(destination, rename.old_schema)
    old_fq = client.fully_qualified_dataset_name()
    with client.with_alternative_dataset_name(rename.new_schema):
        new_fq = client.fully_qualified_dataset_name()
    return f"ALTER SCHEMA {old_fq} RENAME TO {new_fq}"


def _count(client: SqlClientBase[object], qualified: str) -> int:
    rows: Sequence[Sequence[object]] | None = client.execute_sql(
        f"select count(*) from {qualified}"
    )
    [(count,)] = rows or [(0,)]
    return int(str(count))


def copy_table(
    client: SqlClientBase[object], old_schema: str, new_schema: str, table: str
) -> None:
    """Copy ``old_schema.table`` to ``new_schema.table`` and verify row counts."""
    old_ref = _qualify_exact(client, old_schema, table)
    new_ref = f"{_quote_folded(client, new_schema)}.{_quote_exact(client, table)}"
    _ = client.execute_sql(
        f"CREATE OR REPLACE TABLE {new_ref} AS SELECT * FROM {old_ref}"
    )
    old_count = _count(client, old_ref)
    new_count = _count(client, new_ref)
    if old_count != new_count:
        raise RuntimeError(
            f"Row count mismatch copying {old_ref} ({old_count}) "
            f"to {new_ref} ({new_count})"
        )


def _migrate_duck(
    client: SqlClientBase[object],
    rename: SchemaRename,
    actual_old: str,
    actual_new: str | None,
) -> MigrationResult:
    if actual_new is not None and _latest_status(client, rename) != "started":
        raise MigrationConflictError(
            f"{rename.source}: both legacy schema {actual_old} and target schema "
            f"{actual_new} exist without an in-progress migration record"
        )
    tables = _schema_tables(client, actual_old)
    _append_ledger(client, rename, "started")
    _ = client.execute_sql(
        f"CREATE SCHEMA IF NOT EXISTS {_quote_folded(client, rename.new_schema)}"
    )
    for table in tables:
        copy_table(client, actual_old, rename.new_schema, table)
    _ = client.execute_sql(f"DROP SCHEMA {_quote_exact(client, actual_old)} CASCADE")
    _append_ledger(client, rename, "completed")
    return MigrationResult(
        rename.id, rename.source, actual_old, rename.new_schema, tuple(tables)
    )


def _migrate_snowflake(
    destination: TDestinationReferenceArg,
    client: SqlClientBase[object],
    rename: SchemaRename,
    actual_new: str | None,
) -> MigrationResult:
    if actual_new is not None:
        raise MigrationConflictError(
            f"{rename.source}: both legacy schema {rename.old_schema} and target "
            f"schema {actual_new} exist on Snowflake"
        )
    _append_ledger(client, rename, "started")
    _ = client.execute_sql(snowflake_rename_sql(destination, rename))
    _append_ledger(client, rename, "completed")
    return MigrationResult(
        rename.id, rename.source, rename.old_schema, rename.new_schema, ()
    )


def migrate_destination(
    destination: TDestinationReferenceArg, renames: Sequence[SchemaRename]
) -> list[MigrationResult]:
    """Execute ``renames`` on ``destination`` when the legacy schema exists."""
    if not renames:
        return []
    migrated: list[MigrationResult] = []
    with _sql_client(destination, renames[0].new_schema) as client:
        is_snowflake = isinstance(client, SnowflakeSqlClient)
        for rename in renames:
            schemata = _schemata(client)
            actual_old = schemata.get(rename.old_schema.lower())
            if actual_old is None:
                continue
            actual_new = schemata.get(rename.new_schema.lower())
            result = (
                _migrate_snowflake(destination, client, rename, actual_new)
                if is_snowflake
                else _migrate_duck(client, rename, actual_old, actual_new)
            )
            migrated.append(result)
    return migrated


def _has_pending_packages(root: Path) -> bool:
    if not root.is_dir():
        return False
    for entry in root.iterdir():
        if not entry.is_dir():
            continue
        for stage in (
            entry / "normalize" / "extracted",
            entry / "load" / "new",
            entry / "load" / "normalized",
        ):
            if stage.is_dir() and any(
                item for item in stage.iterdir() if not item.name.startswith(".")
            ):
                return True
    return False


def _copy_duckdb_file(old_db: Path, new_db: Path) -> None:
    new_db.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = new_db.with_suffix(".duckdb.migrating")
    _ = shutil.copy2(old_db, tmp)
    os.replace(tmp, new_db)


def _migrate_local_old_target(
    env: Mapping[str, str], where: Target, rename: SchemaRename
) -> list[MigrationResult]:
    assert rename.old_target is not None
    old_where = target(env, rename.old_target)
    old_db = old_where.duckdb_path
    new_db = where.duckdb_path
    if not old_db.is_file():
        return (
            migrate_destination(where.destination(), (rename,))
            if new_db.is_file()
            else []
        )
    if _has_pending_packages(old_where.root):
        raise MigrationConflictError(
            f"{rename.source}: legacy state at {old_where.root} has pending load "
            "packages; complete or discard them before migrating"
        )
    if new_db.is_file():
        with _sql_client(where.destination(), rename.new_schema) as client:
            schemata = _schemata(client)
            status = _latest_status(client, rename)
        if status == "completed" and rename.old_schema.lower() not in schemata:
            old_db.unlink()
            return []
        resumable = status == "started" or (
            rename.old_schema.lower() in schemata
            and rename.new_schema.lower() not in schemata
        )
        if not resumable:
            raise MigrationConflictError(
                f"{rename.source}: both {old_db} and {new_db} exist without an "
                "in-progress migration record"
            )
    else:
        _copy_duckdb_file(old_db, new_db)
    migrated = migrate_destination(where.destination(), (rename,))
    old_db.unlink()
    return migrated


def migrate_target(
    env: Mapping[str, str], source: str, renames: Sequence[SchemaRename]
) -> list[MigrationResult]:
    """Migrate ``source`` on the target selected by ``env``."""
    if not renames:
        return []
    where = target(env, target_name(source))
    if where.warehouse is not None:
        return migrate_destination(where.destination(), renames)
    migrated: list[MigrationResult] = []
    for rename in renames:
        if rename.old_target is not None:
            migrated.extend(_migrate_local_old_target(env, where, rename))
        elif where.duckdb_path.is_file():
            migrated.extend(migrate_destination(where.destination(), (rename,)))
    return migrated


def _pending_message(source: str, pending: Sequence[tuple[str, str]]) -> str:
    details = ", ".join(f"{old} -> {new}" for old, new in pending)
    return (
        f"{source} has unmigrated legacy raw data ({details}). Run "
        "raw_migrations_run or wait for raw_migrations_after_upgrade before "
        "loading or transforming."
    )


def _legacy_local_files(
    env: Mapping[str, str], renames: Sequence[SchemaRename]
) -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    for rename in renames:
        if rename.old_target is None:
            continue
        old_db = target(env, rename.old_target).duckdb_path
        if old_db.is_file():
            new_db = target(env, target_name(rename.source)).duckdb_path
            found.append((str(old_db), str(new_db)))
    return found


def _uncreated_local_duckdb(client: SqlClientBase[object]) -> bool:
    if isinstance(client, DuckDbSqlClient) and not isinstance(
        client, DuckLakeSqlClient
    ):
        db = str(client.credentials.database)
        return db != ":memory:" and not Path(db).is_file()
    return False


def require_migrated(
    pipeline: Pipeline,
    source: str,
    renames: Sequence[SchemaRename],
    env: Mapping[str, str] | None = None,
) -> None:
    """Fail fast when ``source`` still has an unmigrated legacy schema or file."""
    if not renames:
        return
    if env is not None and env.get("ANALYTICS_ENVIRONMENT") == "local":
        files = _legacy_local_files(env, renames)
        if files:
            raise PendingMigrationError(_pending_message(source, files))
    sql_client = pipeline.sql_client()
    if _uncreated_local_duckdb(sql_client):
        return
    with sql_client as client:
        schemata = _schemata(client)
    pending = [
        (schemata[rename.old_schema.lower()], rename.new_schema)
        for rename in renames
        if rename.old_schema.lower() in schemata
    ]
    if pending:
        raise PendingMigrationError(_pending_message(source, pending))


def check_target_migrated(
    env: Mapping[str, str], source: str, renames: Sequence[SchemaRename]
) -> None:
    """Fail fast on the target selected by ``env`` without creating empty files."""
    if not renames:
        return
    where = target(env, target_name(source))
    if where.warehouse is None:
        files = _legacy_local_files(env, renames)
        if files:
            raise PendingMigrationError(_pending_message(source, files))
        if not where.duckdb_path.is_file():
            return
    with _sql_client(where.destination(), dataset_name(source)) as client:
        schemata = _schemata(client)
    pending = [
        (schemata[rename.old_schema.lower()], rename.new_schema)
        for rename in renames
        if rename.old_schema.lower() in schemata
    ]
    if pending:
        raise PendingMigrationError(_pending_message(source, pending))
