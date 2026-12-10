"""Named connections in client.yaml (ADR 0067): BigQuery datasets, Snowflake
schemas, VeraCore systems and groups of Google Sheets tabs, each read with its
own credentials and loaded into a raw dataset of its own (ADR 0058)."""

import re
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Protocol, cast

from analytics_client_config.lanes import Lane
from analytics_client_config.reader import ConfigError, Reader
from analytics_client_config.schedules import (
    Refresh,
    allowed_audit_slots,
    refresh,
)
from analytics_client_config.tables import SheetTab, SqlTable, sheet_tab, sql_table

# Settings every SQL connection takes beside its own.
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
class SheetsConnection:
    """One group of Google Sheets tabs, read with its own service account and
    loaded into ``raw_<connection name>``, each tab into the table it is
    listed under."""

    schedule: Refresh | None
    tables: Mapping[str, SheetTab]


def connections[T](
    reader: Reader,
    parse: Callable[[Reader], T],
    flat_settings: Collection[str] = (),
) -> dict[str, T]:
    """The named connections under ``reader``, each parsed by ``parse``.
    Names are unique only within their source (ADR 0069)."""
    for key in flat_settings:
        if key in reader.values:
            raise ConfigError(
                f"{reader.origin}: {reader.path}: list each connection under a "
                f"connection name, such as {reader.path}.<name>.{key}"
            )
    found: dict[str, T] = {}
    for key in reader.values:
        name = cast(str, key)
        if not _NAME.fullmatch(name):
            raise reader.error(f"must match {_NAME.pattern}", name)
        found[name] = parse(reader.child(name))
    return found


def sheets_connection(source: Reader, lane: Lane) -> SheetsConnection:
    source.only("schedule", "tables")
    return SheetsConnection(
        refresh(source, lane), _tables(source, lambda tab: sheet_tab(tab, lane))
    )


class _WithTables(Protocol):
    @property
    def tables(self) -> Mapping[str, object]: ...


def distinct_table_names(source: Reader, found: Mapping[str, object]) -> None:
    """Refuses two listed tables whose ``<connection>_<table>`` is one name,
    such as table ``d_products`` of ``c`` and table ``products`` of ``c_d``:
    that name names each table's job and schedule."""
    named: dict[str, str] = {}
    for connection, settings in cast(Mapping[str, _WithTables], found).items():
        for table in settings.tables:
            path = f"{source.path}.{connection}.tables.{table}"
            other = named.setdefault(f"{connection}_{table}", path)
            if other != path:
                raise ConfigError(
                    f"{source.origin}: {path} and {other} share the name "
                    f"{connection}_{table}, which names each table's job and "
                    "schedule; rename one"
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


def bigquery_connection(source: Reader, lane: Lane) -> BigQueryConnection:
    source.only("project", "dataset", "billing_project", "location", *_SHARED)
    audits = allowed_audit_slots(lane, windowed=True, weekly_audit=True)
    return BigQueryConnection(
        project=source.text("project", _PROJECT),
        dataset=source.text("dataset", _COLUMN),
        billing_project=source.text("billing_project", _PROJECT),
        location=source.text("location", _LOCATION),
        history_start=source.day("history_start"),
        schedule=refresh(source, lane, audits=audits),
        tables=_tables(source, lambda t: sql_table(t, lane, weekly_audit=True)),
    )


def snowflake_connection(source: Reader, lane: Lane) -> SnowflakeConnection:
    source.only("database", "schema", "warehouse", *_SHARED)
    return SnowflakeConnection(
        database=source.text("database", _SNOWFLAKE_NAME),
        schema=source.text("schema", _SNOWFLAKE_NAME),
        warehouse=source.text("warehouse", _SNOWFLAKE_NAME),
        history_start=source.day("history_start"),
        schedule=refresh(source, lane, audits=allowed_audit_slots(lane, windowed=True)),
        tables=_tables(source, sql_table),
    )
