"""Fail-fast migration gates and legacy pending-package checks (ADR 0073)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path

import dlt
from analytics_client_config import (
    MIGRATION_STATUS_VARIABLE,
    RUNTIME_ENVIRONMENTS,
    ClientConfig,
    SchemaRename,
    pending_legacy_roots,
    pending_migration_sources,
    write_pending_status,
)
from dlt.common.destination import TDestinationReferenceArg
from dlt.common.schema import Schema
from dlt.destinations.impl.duckdb.sql_client import DuckDbSqlClient
from dlt.destinations.impl.ducklake.sql_client import DuckLakeSqlClient
from dlt.destinations.sql_client import SqlClientBase
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.coverage import published
from analytics_ingestion.kit.runtime import (
    dataset_name,
    state_root,
    target,
    target_name,
)


class PendingMigrationError(RuntimeError):
    """Raised when an enabled source still has an unmigrated legacy schema."""


class MissingRawSchemaError(RuntimeError):
    """Raised when a source that has loaded before has no raw schema."""


class MigrationConflictError(RuntimeError):
    """Raised when migrating would overwrite existing data or lose pending state."""


def sql_client(
    destination: TDestinationReferenceArg, dataset: str
) -> SqlClientBase[object]:
    """Open a dlt SQL client for schema inspection or migration."""
    return dlt.dataset(destination, dataset, Schema("migrations")).sql_client


def schemata(client: SqlClientBase[object]) -> dict[str, str]:
    """Lowercase-keyed mapping of existing schema names in the current database."""
    rows: Sequence[Sequence[object]] | None = client.execute_sql(
        "select schema_name from information_schema.schemata "
        "where catalog_name = current_database()"
    )
    return {str(name).lower(): str(name) for (name,) in rows or []}


def legacy_pending_roots(
    env: Mapping[str, str], source: str, renames: Sequence[SchemaRename]
) -> list[Path]:
    """Legacy state folders with uncompleted dlt packages for ``source``."""
    environment = env.get("ANALYTICS_ENVIRONMENT", "")
    if environment not in RUNTIME_ENVIRONMENTS:
        _ = target(env, target_name(source))
    return pending_legacy_roots(
        state_root(env), source, renames, environment=environment
    )


def sync_pending_status(
    env: Mapping[str, str], config: ClientConfig
) -> tuple[str, ...]:
    """Publish payload-free pending migration sources when configured."""
    environment = env.get("ANALYTICS_ENVIRONMENT", "")
    selected = environment if environment in RUNTIME_ENVIRONMENTS else None
    pending = pending_migration_sources(state_root(env), config, environment=selected)
    status_path = env.get(MIGRATION_STATUS_VARIABLE, "").strip()
    if status_path:
        write_pending_status(Path(status_path), pending)
    return pending


def pending_packages_message(source: str, roots: Sequence[Path]) -> str:
    """Actionable error message when legacy dlt load packages block migration."""
    listed = ", ".join(str(path) for path in roots)
    return (
        f"{source}: legacy state at {listed} has pending load packages; "
        "complete or discard them before migrating"
    )


def _pending_message(source: str, pending: Sequence[tuple[str, str]]) -> str:
    details = ", ".join(f"{old} -> {new}" for old, new in pending)
    return (
        f"{source} has unmigrated legacy raw data ({details}). Run "
        "raw_upgrade or wait for raw_upgrade_after_release before "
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


def _check_env_migrated(
    env: Mapping[str, str], source: str, renames: Sequence[SchemaRename]
) -> None:
    pending_roots = [
        (f"pending load packages in {root}", target_name(source))
        for root in legacy_pending_roots(env, source, renames)
    ]
    if pending_roots:
        raise PendingMigrationError(_pending_message(source, pending_roots))
    if env.get("ANALYTICS_ENVIRONMENT") == "local":
        files = _legacy_local_files(env, renames)
        if files:
            raise PendingMigrationError(_pending_message(source, files))


def _raise_if_legacy_schema(
    client: SqlClientBase[object], source: str, renames: Sequence[SchemaRename]
) -> None:
    existing = schemata(client)
    pending = [
        (existing[rename.old_schema.lower()], rename.new_schema)
        for rename in renames
        if rename.old_schema.lower() in existing
    ]
    if pending:
        raise PendingMigrationError(_pending_message(source, pending))


def require_migrated(
    pipeline: Pipeline,
    source: str,
    renames: Sequence[SchemaRename],
    env: Mapping[str, str] | None = None,
) -> None:
    """Fail fast when ``source`` still has an unmigrated legacy schema, file, or
    pending legacy load package."""
    if not renames:
        return
    if env is not None and env.get("ANALYTICS_ENVIRONMENT") in RUNTIME_ENVIRONMENTS:
        _check_env_migrated(env, source, renames)
    sql = pipeline.sql_client()
    if _uncreated_local_duckdb(sql):
        return
    with sql as client:
        _raise_if_legacy_schema(client, source, renames)


def require_raw_schema(pipeline: Pipeline, source: str) -> None:
    """Fail fast when ``source`` has published coverage and its raw schema is
    missing, as after a release renamed the schema and shipped no migration.
    Loading then would start an empty copy beside the rows already loaded."""
    sql = pipeline.sql_client()
    if _uncreated_local_duckdb(sql):
        return
    with sql as client:
        if client.dataset_name.lower() in schemata(client):
            return
        if published(client, source):
            raise MissingRawSchemaError(
                f"{source} has loaded into this warehouse before, but its raw "
                f"schema {client.dataset_name} does not exist. This release "
                "may have renamed the schema without migrating it. Nothing was "
                "loaded. Go back to the previous release. If the schema was "
                f"removed on purpose, run source_drop for {source} first."
            )


def check_target_migrated(
    env: Mapping[str, str], source: str, renames: Sequence[SchemaRename]
) -> None:
    """Fail fast on the target selected by ``env`` without creating empty files."""
    if not renames:
        return
    _check_env_migrated(env, source, renames)
    destination = target(env, target_name(source)).existing()
    if destination is None:
        return
    with sql_client(destination, dataset_name(source)) as client:
        _raise_if_legacy_schema(client, source, renames)
