"""Breaking raw schema migrations across DuckDB, DuckLake, and Snowflake (ADR 0073).

DuckDB and DuckLake lack ``ALTER SCHEMA ... RENAME`` and ``ALTER TABLE ...
SET SCHEMA``, so migrations on those warehouses verify every schema object is a
base table, copy each table with its columns, defaults, and supported
constraints into the target schema, verify exact row counts, columns, and
constraints, drop the legacy schema, and record ``'started'`` and
``'completed'`` rows in the append-only ``pipelines.raw_migrations`` ledger so
interrupted runs resume safely. Snowflake renames the schema in place with
``ALTER SCHEMA ... RENAME TO ...``.

A legacy schema beside a current one that no interrupted migration explains
is a conflict. A migration refuses it unless told to keep the legacy copy
(``replace_current``, ADR 0075), which drops the current schema first.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace

from analytics_client_config import SchemaRename
from dlt.common.destination import TDestinationReferenceArg
from dlt.destinations.impl.snowflake.sql_client import SnowflakeSqlClient
from dlt.destinations.sql_client import SqlClientBase

from analytics_ingestion.kit.migration_files import (
    COLUMNS,
    LEDGER_SCHEMA,
    LEDGER_TABLE,
    append_ledger,
    latest_status,
    prepare_local_target,
    verify_and_remove_legacy_db,
)
from analytics_ingestion.kit.migration_gates import (
    MigrationConflictError,
    PendingMigrationError,
    check_target_migrated,
    legacy_pending_roots,
    pending_packages_message,
    require_migrated,
    schemata,
    sql_client,
)
from analytics_ingestion.kit.runtime import Target, target, target_name

__all__ = [
    "COLUMNS",
    "LEDGER_SCHEMA",
    "LEDGER_TABLE",
    "MigrationConflictError",
    "MigrationResult",
    "PendingMigrationError",
    "check_constraints",
    "check_target_migrated",
    "copy_table",
    "migrate_destination",
    "migrate_target",
    "require_migrated",
    "schema_tables",
    "snowflake_rename_sql",
    "table_rows",
]

SUPPORTED_CONSTRAINTS = frozenset({"NOT NULL", "PRIMARY KEY", "UNIQUE", "CHECK"})
TABLE_CONSTRAINTS = frozenset({"PRIMARY KEY", "UNIQUE", "CHECK"})
UNSUPPORTED_OBJECT_QUERIES: tuple[tuple[str, str], ...] = (
    (
        "sequence",
        (
            "select sequence_name from duckdb_sequences() "
            "where database_name = current_database() and schema_name = %s"
        ),
    ),
    (
        "function",
        (
            "select function_name from duckdb_functions() "
            "where database_name = current_database() and schema_name = %s "
            "and not internal"
        ),
    ),
    (
        "type",
        (
            "select type_name from duckdb_types() "
            "where database_name = current_database() and schema_name = %s "
            "and not internal"
        ),
    ),
    (
        "index",
        (
            "select index_name from duckdb_indexes() "
            "where database_name = current_database() and schema_name = %s"
        ),
    ),
)


@dataclass(frozen=True)
class MigrationResult:
    """Summary of one schema migration executed against a warehouse."""

    migration_id: str
    source: str
    old_schema: str
    new_schema: str
    tables_copied: tuple[str, ...]
    # Rows in each table of a current schema dropped to keep the legacy copy.
    replaced: Mapping[str, int] = field(default_factory=dict[str, int])


def _quote_exact(client: SqlClientBase[object], identifier: str) -> str:
    return client.capabilities.escape_identifier(identifier)


def _quote_folded(client: SqlClientBase[object], identifier: str) -> str:
    folded = client.capabilities.casefold_identifier(identifier)
    return client.capabilities.escape_identifier(folded)


def _qualify_exact(client: SqlClientBase[object], schema: str, table: str) -> str:
    return f"{_quote_exact(client, schema)}.{_quote_exact(client, table)}"


def _unsupported_objects(client: SqlClientBase[object], schema: str) -> list[str]:
    found: list[str] = []
    for kind, query in UNSUPPORTED_OBJECT_QUERIES:
        rows: Sequence[Sequence[object]] | None = client.execute_sql(query, schema)
        for (name,) in rows or []:
            found.append(f"{name} ({kind})")
    return found


def schema_tables(client: SqlClientBase[object], schema: str) -> list[str]:
    rows: Sequence[Sequence[object]] | None = client.execute_sql(
        "select table_name, table_type from information_schema.tables "
        "where table_catalog = current_database() and table_schema = %s",
        schema,
    )
    """The base tables of ``schema``; refuses any other object in it."""
    found: list[str] = []
    unsupported = _unsupported_objects(client, schema)
    for name, kind in rows or []:
        if str(kind).upper() != "BASE TABLE":
            unsupported.append(f"{name} ({kind})")
        else:
            found.append(str(name))
    if unsupported:
        listed = ", ".join(sorted(unsupported))
        raise MigrationConflictError(
            f"Schema {schema} contains non-base-table objects: {listed}"
        )
    return sorted(found)


def snowflake_rename_sql(
    destination: TDestinationReferenceArg, rename: SchemaRename
) -> str:
    """Build Snowflake's ``ALTER SCHEMA ... RENAME TO ...`` DDL offline."""
    client = sql_client(destination, rename.old_schema)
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


def _norm_default(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return None if text.upper() == "NULL" else text


def _table_columns(
    client: SqlClientBase[object], schema: str, table: str
) -> list[tuple[str, str, bool, str | None]]:
    rows: Sequence[Sequence[object]] | None = client.execute_sql(
        "select column_name, data_type, is_nullable, column_default "
        "from duckdb_columns() "
        "where database_name = current_database() "
        "and schema_name = %s and table_name = %s "
        "order by column_index",
        schema,
        table,
    )
    return [
        (str(name), str(dtype), bool(nullable), _norm_default(default))
        for name, dtype, nullable, default in rows or []
    ]


def _table_constraints(
    client: SqlClientBase[object], schema: str, table: str
) -> list[tuple[str, str]]:
    rows: Sequence[Sequence[object]] | None = client.execute_sql(
        "select constraint_type, constraint_text from duckdb_constraints() "
        "where database_name = current_database() "
        "and schema_name = %s and table_name = %s",
        schema,
        table,
    )
    return sorted((str(kind).upper(), str(text)) for kind, text in rows or [])


def _column_ddl(
    client: SqlClientBase[object], col: tuple[str, str, bool, str | None]
) -> str:
    name, dtype, nullable, default = col
    parts = [f"{_quote_exact(client, name)} {dtype}"]
    if default is not None:
        parts.append(f"DEFAULT {default}")
    if not nullable:
        parts.append("NOT NULL")
    return " ".join(parts)


def _verify_copied_table(
    client: SqlClientBase[object], old_schema: str, new_schema: str, table: str
) -> None:
    old_ref = _qualify_exact(client, old_schema, table)
    new_ref = f"{_quote_folded(client, new_schema)}.{_quote_exact(client, table)}"
    old_count = _count(client, old_ref)
    new_count = _count(client, new_ref)
    if old_count != new_count:
        raise RuntimeError(
            f"Row count mismatch copying {old_ref} ({old_count}) "
            f"to {new_ref} ({new_count})"
        )
    old_cols = _table_columns(client, old_schema, table)
    new_cols = _table_columns(client, new_schema, table)
    if old_cols != new_cols:
        raise RuntimeError(f"Column definition mismatch copying {old_ref} to {new_ref}")
    old_cons = _table_constraints(client, old_schema, table)
    new_cons = _table_constraints(client, new_schema, table)
    if old_cons != new_cons:
        raise RuntimeError(f"Constraint mismatch copying {old_ref} to {new_ref}")


def check_constraints(
    client: SqlClientBase[object], schema: str, table: str
) -> list[tuple[str, str]]:
    """``schema.table``'s constraints; refuses one a copy can't carry."""
    constraints = _table_constraints(client, schema, table)
    unsupported = [
        f"{kind}: {text}"
        for kind, text in constraints
        if kind not in SUPPORTED_CONSTRAINTS
    ]
    if unsupported:
        raise MigrationConflictError(
            f"Table {_qualify_exact(client, schema, table)} has unsupported "
            f"constraints: {', '.join(unsupported)}"
        )
    return constraints


def table_rows(client: SqlClientBase[object], schema: str) -> dict[str, int]:
    """The row count of each base table in ``schema``."""
    rows: Sequence[Sequence[object]] | None = client.execute_sql(
        "select table_name from information_schema.tables "
        "where table_catalog = current_database() and table_schema = %s "
        "and table_type = 'BASE TABLE' order by table_name",
        schema,
    )
    return {
        str(name): _count(client, _qualify_exact(client, schema, str(name)))
        for (name,) in rows or []
    }


def _replace_current(
    client: SqlClientBase[object], rename: SchemaRename, old: str, new: str
) -> MigrationResult:
    """Put legacy schema ``old`` in place of conflicting current schema
    ``new``, in one transaction: a failure leaves both as they were. Catch no
    database error in it: dlt's DuckDB client rolls back on one unnoticed."""
    if isinstance(client, SnowflakeSqlClient):
        raise MigrationConflictError("Snowflake can't keep the legacy copy")
    with client.begin_transaction():
        lost = table_rows(client, new)
        _ = client.execute_sql(f"DROP SCHEMA {_quote_exact(client, new)} CASCADE")
        return replace(_migrate_duck(client, rename, old, None), replaced=lost)


def copy_table(
    client: SqlClientBase[object], old_schema: str, new_schema: str, table: str
) -> None:
    """Copy ``old_schema.table`` with its schema and verify rows and constraints."""
    old_ref = _qualify_exact(client, old_schema, table)
    new_ref = f"{_quote_folded(client, new_schema)}.{_quote_exact(client, table)}"
    columns = _table_columns(client, old_schema, table)
    constraints = check_constraints(client, old_schema, table)
    if not columns:
        raise RuntimeError(f"Table {old_ref} reported no columns")
    defs = [_column_ddl(client, col) for col in columns] + [
        text for kind, text in constraints if kind in TABLE_CONSTRAINTS
    ]
    _ = client.execute_sql(f"CREATE OR REPLACE TABLE {new_ref} ({', '.join(defs)})")
    _ = client.execute_sql(f"INSERT INTO {new_ref} SELECT * FROM {old_ref}")
    _verify_copied_table(client, old_schema, new_schema, table)


def _migrate_duck(
    client: SqlClientBase[object],
    rename: SchemaRename,
    actual_old: str,
    actual_new: str | None,
) -> MigrationResult:
    if actual_new is not None and latest_status(client, rename) != "started":
        raise MigrationConflictError(
            f"{rename.source}: both legacy schema {actual_old} and target schema "
            f"{actual_new} exist without an in-progress migration record; "
            "nothing says which copy to keep"
        )
    tables = schema_tables(client, actual_old)
    append_ledger(client, rename, "started")
    _ = client.execute_sql(
        f"CREATE SCHEMA IF NOT EXISTS {_quote_folded(client, rename.new_schema)}"
    )
    for table in tables:
        copy_table(client, actual_old, rename.new_schema, table)
    _ = client.execute_sql(f"DROP SCHEMA {_quote_exact(client, actual_old)} CASCADE")
    append_ledger(client, rename, "completed")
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
    append_ledger(client, rename, "started")
    _ = client.execute_sql(snowflake_rename_sql(destination, rename))
    append_ledger(client, rename, "completed")
    return MigrationResult(
        rename.id, rename.source, rename.old_schema, rename.new_schema, ()
    )


def _finalize_interrupted(
    client: SqlClientBase[object], rename: SchemaRename, actual_new: str | None
) -> MigrationResult | None:
    if actual_new is not None and latest_status(client, rename) == "started":
        append_ledger(client, rename, "completed")
        return MigrationResult(
            rename.id, rename.source, rename.old_schema, actual_new, ()
        )
    return None


def migrate_destination(
    destination: TDestinationReferenceArg,
    renames: Sequence[SchemaRename],
    *,
    replace_current: bool = False,
) -> list[MigrationResult]:
    """Execute ``renames`` on ``destination`` when the legacy schema exists, or
    finalize interrupted cutovers whose ledger still ends in ``started``.
    ``replace_current`` replaces a current schema that conflicts."""
    if not renames:
        return []
    migrated: list[MigrationResult] = []
    with sql_client(destination, renames[0].new_schema) as client:
        is_snowflake = isinstance(client, SnowflakeSqlClient)
        for rename in renames:
            found = schemata(client)
            actual_old = found.get(rename.old_schema.lower())
            actual_new = found.get(rename.new_schema.lower())
            if actual_old is None:
                if (
                    done := _finalize_interrupted(client, rename, actual_new)
                ) is not None:
                    migrated.append(done)
                continue
            started = latest_status(client, rename) == "started"
            if replace_current and actual_new and not started:
                result = _replace_current(client, rename, actual_old, actual_new)
            elif is_snowflake:
                result = _migrate_snowflake(destination, client, rename, actual_new)
            else:
                result = _migrate_duck(client, rename, actual_old, actual_new)
            migrated.append(result)
    return migrated


def _migrate_existing(
    where: Target, rename: SchemaRename, replace_current: bool
) -> list[MigrationResult]:
    destination = where.existing()
    if destination is None:
        return []
    return migrate_destination(destination, (rename,), replace_current=replace_current)


def _migrate_local_old_target(
    env: Mapping[str, str], where: Target, rename: SchemaRename, replace_current: bool
) -> list[MigrationResult]:
    assert rename.old_target is not None
    old_db = target(env, rename.old_target).duckdb_path
    if not old_db.is_file():
        return _migrate_existing(where, rename, replace_current)
    done, expected_digest = prepare_local_target(
        where, rename, old_db, replace_current=replace_current
    )
    if done:
        return []
    migrated = migrate_destination(where.destination(), (rename,))
    verify_and_remove_legacy_db(old_db, expected_digest, rename.source)
    return migrated


def migrate_target(
    env: Mapping[str, str],
    source: str,
    renames: Sequence[SchemaRename],
    *,
    replace_current: bool = False,
) -> list[MigrationResult]:
    """Migrate ``source`` on the target ``env`` selects (``migrate_destination``)."""
    if not renames:
        return []
    pending = legacy_pending_roots(env, source, renames)
    if pending:
        raise MigrationConflictError(pending_packages_message(source, pending))
    where = target(env, target_name(source))
    if where.warehouse is not None:
        return migrate_destination(
            where.destination(), renames, replace_current=replace_current
        )
    migrated: list[MigrationResult] = []
    for rename in renames:
        if rename.old_target is not None:
            migrated.extend(
                _migrate_local_old_target(env, where, rename, replace_current)
            )
        else:
            migrated.extend(_migrate_existing(where, rename, replace_current))
    return migrated
