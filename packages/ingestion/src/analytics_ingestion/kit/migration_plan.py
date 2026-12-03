"""What migrating a source's legacy raw schemas would do, read without
changing anything (ADR 0075).

Each declared rename gets one action:

* ``none``: no legacy schema; nothing to migrate.
* ``migrate``: the legacy schema moves to its current name.
* ``resume``: an interrupted migration finishes.
* ``conflict``: the legacy and the current schema both hold tables and no
  interrupted migration explains it. A migration refuses unless it is told
  to keep the legacy copy. The plan counts each copy's rows, by table.
* ``refuse``: a migration refuses whatever it is told, and ``reason`` says
  why: pending legacy load packages, or an object or constraint a copy can't
  carry.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

from analytics_client_config import SchemaRename
from dlt.common.destination import TDestinationReferenceArg
from dlt.destinations.impl.snowflake.sql_client import SnowflakeSqlClient
from dlt.destinations.sql_client import SqlClientBase

from analytics_ingestion.kit.migration_files import latest_status, receipt_matches
from analytics_ingestion.kit.migration_gates import (
    MigrationConflictError,
    legacy_pending_roots,
    pending_packages_message,
    schemata,
    sql_client,
)
from analytics_ingestion.kit.migrations import (
    check_constraints,
    schema_tables,
    table_rows,
)
from analytics_ingestion.kit.runtime import Target, target, target_name

NONE = "none"
MIGRATE = "migrate"
RESUME = "resume"
CONFLICT = "conflict"
REFUSE = "refuse"
ACTIONS = (NONE, MIGRATE, RESUME, CONFLICT, REFUSE)


@dataclass(frozen=True)
class RenamePlan:
    """What a migration would do with one declared rename."""

    migration_id: str
    # The legacy schema as the warehouse spells it, when it exists.
    old_schema: str
    new_schema: str
    action: str
    reason: str | None = None
    legacy_rows: Mapping[str, int] = field(default_factory=dict[str, int])
    current_rows: Mapping[str, int] = field(default_factory=dict[str, int])


def _refusal(client: SqlClientBase[object], schema: str) -> str | None:
    """Why a copy of ``schema`` would be refused, on DuckDB and DuckLake."""
    if isinstance(client, SnowflakeSqlClient):
        return None
    try:
        for table in schema_tables(client, schema):
            _ = check_constraints(client, schema, table)
    except MigrationConflictError as error:
        return str(error)
    return None


def _plan(client: SqlClientBase[object], rename: SchemaRename) -> RenamePlan:
    found = schemata(client)
    old = found.get(rename.old_schema.lower())
    new = found.get(rename.new_schema.lower())
    if old is None and new is None:
        return RenamePlan(rename.id, rename.old_schema, rename.new_schema, NONE)
    started = latest_status(client, rename) == "started"
    if old is None:
        action = RESUME if started else NONE
        return RenamePlan(rename.id, rename.old_schema, rename.new_schema, action)
    legacy = table_rows(client, old)
    if new is not None and not started:
        return RenamePlan(
            rename.id,
            old,
            rename.new_schema,
            CONFLICT,
            f"{rename.source} has tables under both its legacy schema {old} "
            f"and its current schema {new}",
            legacy,
            table_rows(client, new),
        )
    if (reason := _refusal(client, old)) is not None:
        return RenamePlan(rename.id, old, rename.new_schema, REFUSE, reason, legacy)
    action = MIGRATE if new is None else RESUME
    return RenamePlan(rename.id, old, rename.new_schema, action, None, legacy)


def plan_destination(
    destination: TDestinationReferenceArg, renames: Sequence[SchemaRename]
) -> list[RenamePlan]:
    """What ``migrate_destination`` would do with each of ``renames``."""
    if not renames:
        return []
    with sql_client(destination, renames[0].new_schema) as client:
        return [_plan(client, rename) for rename in renames]


def legacy_home(env: Mapping[str, str], source: str, rename: SchemaRename) -> Target:
    """Where ``rename``'s legacy schema is: on the local target, a named
    connection's legacy DuckDB file while it exists; else ``source``'s target."""
    where = target(env, target_name(source))
    if where.warehouse is None and rename.old_target is not None:
        legacy = target(env, rename.old_target)
        if legacy.duckdb_path.is_file():
            return legacy
    return where


def _rows(where: Target, rename: SchemaRename, schema: str) -> dict[str, int]:
    with sql_client(where.destination(), rename.new_schema) as client:
        actual = schemata(client).get(schema.lower())
        return {} if actual is None else table_rows(client, actual)


def _plan_local(where: Target, legacy: Target, rename: SchemaRename) -> RenamePlan:
    """A named connection whose legacy DuckDB file still exists."""
    if not where.duckdb_path.is_file():
        [plan] = plan_destination(legacy.destination(), (rename,))
        return plan
    if receipt_matches(where, rename, legacy.duckdb_path):
        rows = _rows(legacy, rename, rename.old_schema)
        return RenamePlan(
            rename.id, rename.old_schema, rename.new_schema, RESUME, None, rows
        )
    return RenamePlan(
        rename.id,
        rename.old_schema,
        rename.new_schema,
        CONFLICT,
        f"{rename.source} has both its legacy file {legacy.duckdb_path} and "
        f"its current file {where.duckdb_path}",
        _rows(legacy, rename, rename.old_schema),
        _rows(where, rename, rename.new_schema),
    )


def plan_target(
    env: Mapping[str, str], source: str, renames: Sequence[SchemaRename]
) -> list[RenamePlan]:
    """What ``migrate_target`` would do for ``source`` on the target ``env``
    selects. Creates no file and writes nothing."""
    pending = legacy_pending_roots(env, source, renames)
    if pending:
        reason = pending_packages_message(source, pending)
        return [
            RenamePlan(r.id, r.old_schema, r.new_schema, REFUSE, reason)
            for r in renames
        ]
    where = target(env, target_name(source))
    plans: list[RenamePlan] = []
    for rename in renames:
        legacy = legacy_home(env, source, rename)
        if legacy.duckdb_path != where.duckdb_path:
            plans.append(_plan_local(where, legacy, rename))
            continue
        destination = where.existing()
        if destination is None:
            plans.append(
                RenamePlan(rename.id, rename.old_schema, rename.new_schema, NONE)
            )
        else:
            plans.extend(plan_destination(destination, (rename,)))
    return plans
