"""Fail-fast migration gates and legacy pending-package checks (ADR 0072)."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import cast

import dlt
from analytics_client_config import SchemaRename
from dlt.common.destination import TDestinationReferenceArg
from dlt.common.schema import Schema
from dlt.destinations.impl.duckdb.sql_client import DuckDbSqlClient
from dlt.destinations.impl.ducklake.sql_client import DuckLakeSqlClient
from dlt.destinations.sql_client import SqlClientBase
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import dataset_name, target, target_name

ENVIRONMENTS = ("local", "development", "production")


class PendingMigrationError(RuntimeError):
    """Raised when an enabled source still has an unmigrated legacy schema."""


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


def _has_pending_in_dir(entry: Path) -> bool:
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


def _is_legacy_pipeline(entry: Path, old_schemas: frozenset[str]) -> bool:
    state_file = entry / "state.json"
    try:
        raw = cast(object, json.loads(state_file.read_text()))
    except (OSError, ValueError):
        return True
    parsed = json_object(raw)
    if parsed is None:
        return True
    dataset = parsed.get("dataset_name")
    if not isinstance(dataset, str) or not dataset.strip():
        return True
    return dataset.strip().lower() in old_schemas


def _pending_in_root(root: Path, old_schemas: frozenset[str] | None) -> bool:
    if not root.is_dir():
        return False
    for entry in root.iterdir():
        if not entry.is_dir() or not _has_pending_in_dir(entry):
            continue
        if old_schemas is None or _is_legacy_pipeline(entry, old_schemas):
            return True
    return False


def legacy_pending_roots(
    env: Mapping[str, str], source: str, renames: Sequence[SchemaRename]
) -> list[Path]:
    """Legacy state folders with uncompleted dlt packages for ``source``."""
    old_schemas = frozenset(rename.old_schema.lower() for rename in renames)
    roots: list[Path] = []
    seen: set[Path] = set()
    where = target(env, target_name(source))
    if _pending_in_root(where.root, old_schemas):
        roots.append(where.root)
        seen.add(where.root)
    for rename in renames:
        if rename.old_target is None:
            continue
        old_root = target(env, rename.old_target).root
        if old_root not in seen and _pending_in_root(old_root, None):
            roots.append(old_root)
            seen.add(old_root)
    return roots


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
    if env is not None and env.get("ANALYTICS_ENVIRONMENT") in ENVIRONMENTS:
        _check_env_migrated(env, source, renames)
    sql = pipeline.sql_client()
    if _uncreated_local_duckdb(sql):
        return
    with sql as client:
        _raise_if_legacy_schema(client, source, renames)


def check_target_migrated(
    env: Mapping[str, str], source: str, renames: Sequence[SchemaRename]
) -> None:
    """Fail fast on the target selected by ``env`` without creating empty files."""
    if not renames:
        return
    _check_env_migrated(env, source, renames)
    where = target(env, target_name(source))
    if where.warehouse is None and not where.duckdb_path.is_file():
        return
    with sql_client(where.destination(), dataset_name(source)) as client:
        _raise_if_legacy_schema(client, source, renames)
