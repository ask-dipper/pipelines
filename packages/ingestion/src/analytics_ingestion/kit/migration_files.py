"""Migration ledger receipts and verified local DuckDB file copies (ADR 0073)."""

from __future__ import annotations

import hashlib
import os
import shutil
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

import dlt
import duckdb
from analytics_client_config import SchemaRename
from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.destinations.sql_client import SqlClientBase

from analytics_ingestion.kit.migration_gates import (
    MigrationConflictError,
    schemata,
    sql_client,
)
from analytics_ingestion.kit.runtime import Target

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

FILE_LEDGER_TABLE = "raw_migration_files"
FILE_COLUMNS: Mapping[str, str] = {
    "migration_id": "varchar",
    "source": "varchar",
    "old_schema": "varchar",
    "new_schema": "varchar",
    "source_sha256": "varchar",
    "recorded_at": "timestamp with time zone",
}


# Migrates the legacy schema of a staged copy of a legacy DuckDB file.
type Settle = Callable[[SqlClientBase[object]], None]


def _ensure_ledger_table(
    client: SqlClientBase[object], table: str, columns: Mapping[str, str]
) -> None:
    declared = ", ".join(f"{name} {kind} not null" for name, kind in columns.items())
    for statement in (
        f"create schema if not exists {client.fully_qualified_dataset_name()}",
        f"create table if not exists {table} ({declared})",
    ):
        _ = client.execute_sql(statement)


def append_ledger(
    client: SqlClientBase[object], rename: SchemaRename, status: str
) -> None:
    """Append a ``'started'`` or ``'completed'`` row to ``pipelines.raw_migrations``."""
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
        # Made first, never on a failed insert: dlt's DuckDB client rolls back
        # on any error, which would end a caller's transaction unnoticed.
        _ensure_ledger_table(client, table, COLUMNS)
        _ = client.execute_sql(insert, *row)


def latest_status(client: SqlClientBase[object], rename: SchemaRename) -> str | None:
    """Return the latest status recorded in ``pipelines.raw_migrations``, or None."""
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


def _wal_path(db: Path) -> Path:
    return db.with_name(f"{db.name}.wal")


def _file_sha256(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def _record_file_digest(
    client: SqlClientBase[object], rename: SchemaRename, digest: str
) -> None:
    row = (
        rename.id,
        rename.source,
        rename.old_schema,
        rename.new_schema,
        digest,
        datetime.now(UTC),
    )
    with client.with_alternative_dataset_name(LEDGER_SCHEMA):
        table = client.make_qualified_table_name(FILE_LEDGER_TABLE)
        columns = ", ".join(FILE_COLUMNS)
        insert = f"insert into {table} ({columns}) values (%s, %s, %s, %s, %s, %s)"
        try:
            _ = client.execute_sql(insert, *row)
        except DestinationUndefinedEntity:
            _ensure_ledger_table(client, table, FILE_COLUMNS)
            _ = client.execute_sql(insert, *row)


def _latest_file_digest(
    client: SqlClientBase[object], rename: SchemaRename
) -> str | None:
    with client.with_alternative_dataset_name(LEDGER_SCHEMA):
        table = client.make_qualified_table_name(FILE_LEDGER_TABLE)
        query = (
            f"select source_sha256 from {table} "
            "where migration_id = %s and source = %s "
            "and old_schema = %s and new_schema = %s "
            "order by recorded_at desc limit 1"
        )
        try:
            rows: Sequence[Sequence[object]] | None = client.execute_sql(
                query,
                rename.id,
                rename.source,
                rename.old_schema,
                rename.new_schema,
            )
        except DestinationUndefinedEntity:
            return None
    if not rows:
        return None
    return str(rows[0][0])


def _checkpoint_legacy_db(old_db: Path, source: str) -> str:
    # Replay and flush any uncheckpointed WAL before hashing and copying.
    with duckdb.connect(str(old_db)) as con:
        _ = con.execute("CHECKPOINT")
    if _wal_path(old_db).exists():
        raise MigrationConflictError(
            f"{source}: database {old_db} still has an active WAL file"
        )
    return _file_sha256(old_db)


def _copy_duckdb_file(
    old_db: Path, new_db: Path, rename: SchemaRename, settle: Settle | None = None
) -> str:
    digest = _checkpoint_legacy_db(old_db, rename.source)
    new_db.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = new_db.with_name(f"{new_db.name}.migrating")
    _ = shutil.copy2(old_db, tmp)
    try:
        with sql_client(dlt.destinations.duckdb(str(tmp)), rename.new_schema) as client:
            _record_file_digest(client, rename, digest)
            append_ledger(client, rename, "started")
            if settle is not None:
                settle(client)
            _ = client.execute_sql("CHECKPOINT")
        if _wal_path(tmp).exists():
            raise MigrationConflictError(
                f"{rename.source}: staging copy {tmp} retained an uncheckpointed WAL"
            )
        os.replace(tmp, new_db)
    except BaseException:
        tmp.unlink(missing_ok=True)
        _wal_path(tmp).unlink(missing_ok=True)
        raise
    return digest


def verify_and_remove_legacy_db(
    old_db: Path, expected_digest: str, source: str
) -> None:
    """Remove ``old_db`` only after confirming it has not changed since the copy."""
    if _wal_path(old_db).exists() or _file_sha256(old_db) != expected_digest:
        raise MigrationConflictError(
            f"{source}: legacy database {old_db} changed after copy; "
            "refusing to delete it"
        )
    old_db.unlink()
    _wal_path(old_db).unlink(missing_ok=True)


def receipt_matches(where: Target, rename: SchemaRename, old_db: Path) -> bool:
    """Whether ``where``'s DuckDB file records that it was copied from
    ``old_db`` as it is now."""
    if _wal_path(old_db).exists():
        return False
    with sql_client(where.destination(), rename.new_schema) as client:
        recorded = _latest_file_digest(client, rename)
    return recorded is not None and recorded == _file_sha256(old_db)


def prepare_local_target(
    where: Target, rename: SchemaRename, old_db: Path, settle: Settle | None = None
) -> tuple[bool, str]:
    """Ensure ``where.duckdb_path`` holds a verified copy of ``old_db``.
    Given ``settle``, a file that isn't such a copy is replaced by one that
    ``settle`` has migrated: the current file goes only for a whole one.

    Returns ``(already_finished_and_cleaned, expected_source_sha256)``.
    """
    new_db = where.duckdb_path
    if not new_db.is_file():
        return False, _copy_duckdb_file(old_db, new_db, rename)
    if _wal_path(old_db).exists():
        raise MigrationConflictError(
            f"{rename.source}: both {old_db} (with active WAL) and {new_db} exist"
        )
    old_digest = _file_sha256(old_db)
    with sql_client(where.destination(), rename.new_schema) as client:
        recorded = _latest_file_digest(client, rename)
        found = schemata(client)
        status = latest_status(client, rename)
    if recorded is None or recorded != old_digest:
        if settle is not None:
            # The copy takes the current file's place in one step, so leave
            # no write-ahead log of the current file for it to inherit.
            _ = _checkpoint_legacy_db(new_db, rename.source)
            return False, _copy_duckdb_file(old_db, new_db, rename, settle)
        raise MigrationConflictError(
            f"{rename.source}: both {old_db} and {new_db} exist without a "
            "matching migration file receipt"
        )
    if status == "completed" and rename.old_schema.lower() not in found:
        verify_and_remove_legacy_db(old_db, old_digest, rename.source)
        return True, old_digest
    if status == "started":
        return False, old_digest
    raise MigrationConflictError(
        f"{rename.source}: both {old_db} and {new_db} exist in an unexpected state"
    )
