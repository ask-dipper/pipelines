"""Named connections in client.yaml (ADR 0067): BigQuery datasets, Snowflake
schemas, VeraCore systems and groups of Google Sheets tabs, each read with its
own credentials and loaded into a raw dataset of its own (ADR 0058)."""

import re
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import date
from typing import cast

from analytics_client_config.lanes import LANES
from analytics_client_config.reader import ConfigError, Reader
from analytics_client_config.schedules import Refresh, refresh
from analytics_client_config.tables import SheetTab, SqlTable, sheet_tab, sql_table

# Sources whose every entry is a named connection, enabled as
# ``<source>.<connection>``. A connection's name names its raw dataset and
# state folder, so no two connections and no source share one.
CONNECTION_SOURCES = ("bigquery", "snowflake", "veracore", "google_sheets")
# What to say when a connection source's block sets its own settings directly,
# as it did before the source took named connections.
_FLAT = {
    "veracore": (
        ("history_start", "schedule"),
        (
            "list each VeraCore system under a connection name, such as "
            "sources.veracore.<name>.history_start"
        ),
    ),
    "google_sheets": (
        ("tables", "schedule"),
        (
            "list each group of tabs under a connection name, such as "
            "sources.google_sheets.<name>.tables"
        ),
    ),
}
# Settings every connection takes beside its own.
_SHARED = ("history_start", "schedule", "tables")
_NAME = re.compile(r"[a-z][a-z0-9_]*")
_COLUMN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_PROJECT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")
_LOCATION = re.compile(r"[A-Za-z0-9-]+")
# A Snowflake identifier as written unquoted, which Snowflake reads uppercase.
_SNOWFLAKE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")


@dataclass(frozen=True)
class BigQueryConnection:
    """One BigQuery dataset, read with its own service account and loaded into
    ``raw_<connection name>``. Tables load by their source names; windowed
    ones from ``history_start``, a day in the reporting time zone."""

    project: str
    dataset: str
    billing_project: str
    location: str
    history_start: date
    schedule: Refresh | None
    tables: Mapping[str, SqlTable]


@dataclass(frozen=True)
class SnowflakeConnection:
    """One schema of a Snowflake database, read with its own key pair and
    warehouse and loaded into ``raw_<connection name>``. A data share, such
    as a vendor's export, is read as the database it is mounted as. Tables
    load by their source names; windowed ones from ``history_start``, a day
    in the reporting time zone."""

    database: str
    schema: str
    warehouse: str
    history_start: date
    schedule: Refresh | None
    tables: Mapping[str, SqlTable]


@dataclass(frozen=True)
class WindowedConnection:
    """One account of a windowed source, such as one VeraCore system, read
    from ``history_start``, a day in the reporting time zone."""

    history_start: date
    schedule: Refresh | None


@dataclass(frozen=True)
class SheetsConnection:
    """One group of Google Sheets tabs, read with its own service account and
    loaded into ``raw_<connection name>``, each tab into the table it is
    listed under."""

    schedule: Refresh | None
    tables: Mapping[str, SheetTab]


def connections[T](
    reader: Reader, reserved: Collection[str], parse: Callable[[Reader], T]
) -> dict[str, T]:
    """The named connections under ``reader``, each parsed by ``parse``. A
    name may not be one of the ``reserved`` source names."""
    source = reader.path.rpartition(".")[2]
    if source in _FLAT:
        settings, message = _FLAT[source]
        if any(key in reader.values for key in settings):
            raise ConfigError(f"{reader.origin}: {reader.path}: {message}")
    found: dict[str, T] = {}
    for key in reader.values:
        name = cast(str, key)
        if not _NAME.fullmatch(name):
            raise reader.error(f"must match {_NAME.pattern}", name)
        if name in reserved:
            raise reader.error("must not reuse a source name", name)
        found[name] = parse(reader.child(name))
    return found


def unique_names(sources: Reader, listed: Mapping[str, Collection[str]]) -> None:
    """Refuse a connection name used under two connection sources, as both
    would load ``raw_<connection>``. ``listed`` holds each source's names in
    ``CONNECTION_SOURCES`` order; the later use is the one named."""
    seen: dict[str, str] = {}
    for source, names in listed.items():
        for name in names:
            if name in seen:
                raise sources.child(source).error(
                    f"must not reuse the name of {seen[name]}.{name}", name
                )
            seen[name] = source


def windowed_connection(source: Reader, name: str) -> WindowedConnection:
    source.only("history_start", "schedule")
    return WindowedConnection(source.day("history_start"), refresh(source, LANES[name]))


def sheets_connection(source: Reader) -> SheetsConnection:
    source.only("schedule", "tables")
    return SheetsConnection(
        refresh(source, LANES["google_sheets"]), _tables(source, sheet_tab)
    )


def _tables[T](source: Reader, parse: Callable[[Reader], T]) -> dict[str, T]:
    """``tables`` of a connection: each table it loads, by the table's name,
    parsed by ``parse``."""
    tables = source.child("tables")
    if not tables.values:
        raise source.error("must be a nonempty mapping of table names", "tables")
    parsed: dict[str, T] = {}
    for table_key in tables.values:
        table = cast(str, table_key)
        if not _NAME.fullmatch(table):
            raise tables.error(f"must match {_NAME.pattern}", table)
        parsed[table] = parse(tables.child(table))
    return parsed


def bigquery_connection(source: Reader) -> BigQueryConnection:
    source.only("project", "dataset", "billing_project", "location", *_SHARED)
    return BigQueryConnection(
        project=source.text("project", _PROJECT),
        dataset=source.text("dataset", _COLUMN),
        billing_project=source.text("billing_project", _PROJECT),
        location=source.text("location", _LOCATION),
        history_start=source.day("history_start"),
        schedule=refresh(source, LANES["bigquery"]),
        tables=_tables(source, sql_table),
    )


def snowflake_connection(source: Reader) -> SnowflakeConnection:
    source.only("database", "schema", "warehouse", *_SHARED)
    return SnowflakeConnection(
        database=source.text("database", _SNOWFLAKE_NAME),
        schema=source.text("schema", _SNOWFLAKE_NAME),
        warehouse=source.text("warehouse", _SNOWFLAKE_NAME),
        history_start=source.day("history_start"),
        schedule=refresh(source, LANES["snowflake"]),
        tables=_tables(source, sql_table),
    )
