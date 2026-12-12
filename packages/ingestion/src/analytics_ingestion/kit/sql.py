"""The tables of one SQL connection for one window (ADR 0058), shared by the
BigQuery and Snowflake sources.

dlt's ``sql_database`` does the work: it reflects each table's column types
and streams the query result in chunks. A table with a ``window_column`` is
windowed: its query keeps the rows where ``window_column >= start and
window_column < end`` and they merge on its primary key, so reading a window
twice is harmless. Its ``<table>_keys`` snapshot reads each primary key the
table has now, once, and prunes it (``kit.prune``): a row deleted
at the source is deleted from raw at the next read of its keys. A table too
large to list sets ``prune_deletes`` off and has no keys snapshot. Any other
table is a snapshot, read in full and replaced; with ``keep_history`` each
read is kept instead, its rows stamped with ``_snapshot_at``, the window's
end, and merged on it, so a read of the same window replaces only itself.

A source supplies a ``Database``: the engine, the schema its tables are in
and ``type_adapter``, which turns the driver's reflected column types into the
generic SQLAlchemy ones dlt maps: a timestamp with a time zone is a
``DateTime(timezone=True)``, one without a plain ``DateTime``.
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import sqlalchemy as sa
from analytics_client_config import SqlTable
from dlt.common.schema.typing import TSchemaContract
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.sources.sql_database import sql_database, sql_table
from dlt.sources.sql_database.schema_types import SelectAny, TypeEngineAny

from analytics_ingestion.kit import windowed

type TypeAdapter = Callable[[TypeEngineAny], TypeEngineAny]

CHUNK_SIZE = 1000
SNAPSHOT_AT = "_snapshot_at"
# The snapshot that lists every key of a windowed table.
KEYS_SUFFIX = "_keys"
# The hint on a key listing that names the table whose keys it lists, so a
# table that merely carries the suffix is never taken for one.
KEYS_OF = "x-keys-of"
CONTRACT: TSchemaContract = {
    "tables": "evolve",
    "columns": "evolve",
    "data_type": "freeze",
}


@dataclass(frozen=True)
class Database:
    """Where a connection's tables are read: ``engine`` signed in, ``schema``
    holding the tables, and ``type_adapter`` for the driver's column types."""

    engine: sa.Engine
    schema: str
    type_adapter: TypeAdapter


def manifest(
    source: str, tables: Mapping[str, SqlTable], relation: str
) -> tuple[windowed.Table, ...]:
    """Each table of ``relation``, and for a windowed one the snapshot of its
    keys. ``source`` names the connection in errors."""
    found = tuple(
        table
        for name, spec in tables.items()
        for table in _manifest_tables(name, spec, relation)
    )
    names = [table.name for table in found]
    if len(set(names)) < len(names):
        raise ValueError(f"{source}: a table is named like another's keys")
    return found


def _manifest_tables(
    name: str, spec: SqlTable, relation: str
) -> tuple[windowed.Table, ...]:
    table = _manifest_table(name, spec, relation)
    if not _lists_keys(spec):
        return (table,)
    keys = ", ".join(spec.primary_key)
    listed = windowed.Table(
        f"{name}{KEYS_SUFFIX}",
        spec.primary_key,
        None,
        f"The {keys} of every row {relation}.{name} has now; rows of {name} "
        "it no longer lists were deleted at the source.",
        prunes=name,
    )
    return (table, listed)


def _manifest_table(name: str, spec: SqlTable, relation: str) -> windowed.Table:
    if spec.keep_history:
        about = (
            f"Every row of {relation}.{name} at each read, which {SNAPSHOT_AT} "
            "names; a read never replaces an earlier one."
        )
    elif spec.window_column is None:
        about = f"Every row of {relation}.{name}, replaced in full by each read."
    else:
        keys = ", ".join(spec.primary_key)
        deletes = (
            f"{name}{KEYS_SUFFIX} prunes rows deleted at the source."
            if spec.prune_deletes
            else "rows deleted at the source stay."
        )
        about = (
            f"Rows of {relation}.{name} by {spec.window_column}, merged on {keys}; "
            + deletes
        )
    return windowed.Table(name, spec.primary_key, spec.window_column, about)


def _required_keys(table: sa.Table, keys: tuple[str, ...]) -> sa.Table:
    """Match dlt's primary key hint before it compares the frozen schema."""
    for key in keys:
        if key in table.c:
            table.c[key].nullable = False
    return table


def read_tables(
    database: Database,
    tables: Mapping[str, SqlTable],
    window: tuple[datetime, datetime],
    time_zone: str,
) -> DltSource:
    """One resource per table: windowed tables keep the rows in ``window``,
    snapshots every row; a date window column reads the days of
    ``time_zone`` the window touches. A table is reflected only when it is
    read."""
    engine, schema, type_adapter = (
        database.engine,
        database.schema,
        database.type_adapter,
    )

    def adapt(query: SelectAny, table: sa.Table) -> SelectAny:
        column = tables[table.name].window_column
        if column is None:
            return query
        if column not in table.c:
            raise ValueError(f"{schema}.{table.name} has no column {column}")
        start, end = bounds(type_adapter(table.c[column].type), *window, time_zone)
        return query.where(table.c[column] >= start).where(table.c[column] < end)

    found = sql_database(
        credentials=engine,
        schema=schema,
        table_names=list(tables),
        chunk_size=CHUNK_SIZE,
        reflection_level="full_with_precision",
        # dlt's own default warns that this setting is deprecated.
        detect_precision_hints=None,
        defer_table_reflect=True,
        table_adapter_callback=lambda table: _required_keys(
            table, tables[table.name].primary_key
        ),
        query_adapter_callback=adapt,
        type_adapter_callback=type_adapter,
    )
    for name, spec in tables.items():
        resource = found.resources[name]
        _ = resource.apply_hints(
            write_disposition="replace" if spec.window_column is None else "merge",
            primary_key=list(spec.primary_key) or None,
            # New columns are added; a column whose type changes fails the load.
            schema_contract=CONTRACT,
        )
        if spec.keep_history:
            _ = _keep_history(resource, window[1])
        if _lists_keys(spec):
            found.resources.add(_key_listing(database, name, spec))
    return found


def _lists_keys(spec: SqlTable) -> bool:
    """Whether windowed ``spec`` comes with a ``<table>_keys`` snapshot."""
    return spec.window_column is not None and spec.prune_deletes


def _key_listing(database: Database, name: str, spec: SqlTable) -> DltResource:
    """``<name>_keys``: the primary key of every row of table ``name``, a
    query of only those columns. It lists each key once, since a source may
    hold exact copies of a row, which the windowed table merges into one."""
    return (
        sql_table(
            credentials=database.engine,
            table=name,
            schema=database.schema,
            included_columns=list(spec.primary_key),
            table_adapter_callback=lambda table: _required_keys(
                table, spec.primary_key
            ),
            query_adapter_callback=_distinct,
            chunk_size=CHUNK_SIZE,
            reflection_level="full_with_precision",
            defer_table_reflect=True,
            type_adapter_callback=database.type_adapter,
        )
        .with_name(f"{name}{KEYS_SUFFIX}")
        .apply_hints(
            table_name=f"{name}{KEYS_SUFFIX}",
            write_disposition="replace",
            primary_key=list(spec.primary_key),
            schema_contract=CONTRACT,
            additional_table_hints={KEYS_OF: name},
        )
    )


def _distinct(query: SelectAny, _table: sa.Table) -> SelectAny:
    return query.distinct()


def _keep_history(resource: DltResource, read_at: datetime) -> DltResource:
    """Stamp each row with ``read_at`` and merge on it: dlt deletes the rows
    of an earlier load of the same read and keeps every other read."""

    def stamp(row: dict[str, object]) -> dict[str, object]:
        return {**row, SNAPSHOT_AT: read_at}

    return resource.add_map(stamp).apply_hints(
        write_disposition={"disposition": "merge", "strategy": "delete-insert"},
        merge_key=SNAPSHOT_AT,
        columns={
            SNAPSHOT_AT: {
                "data_type": "timestamp",
                "nullable": False,
                "description": "The read this row is from: the end of its window.",
            }
        },
    )


def bounds(
    column: TypeEngineAny, start: datetime, end: datetime, time_zone: str
) -> tuple[datetime | date, datetime | date]:
    """The window as values of ``column``'s type, after the source's type
    adapter. A timestamp without a time zone is read as UTC. A date is a day
    of ``time_zone``, the reporting time zone: the window reads every day it
    touches there, so a reread of a day reads all of it."""
    if isinstance(column, sa.Date) and not isinstance(column, sa.DateTime):
        first, last = windowed.local_days(start, end, time_zone)
        return first, last + timedelta(days=1)
    start, end = start.astimezone(UTC), end.astimezone(UTC)
    if isinstance(column, sa.DateTime):
        if column.timezone:
            return start, end
        return start.replace(tzinfo=None), end.replace(tzinfo=None)
    raise ValueError(f"A window column must be a date or timestamp: {column}")
