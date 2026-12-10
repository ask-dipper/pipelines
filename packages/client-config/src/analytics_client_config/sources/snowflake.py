"""Snowflake named-connection declaration for client.yaml."""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date

from analytics_client_config.connections import tables
from analytics_client_config.reader import Reader
from analytics_client_config.schedules import Refresh, Rules
from analytics_client_config.schema import (
    TABLES_SCHEMA,
    Schema,
    day_schema,
    object_schema,
    schedule_schema,
    text_schema,
)
from analytics_client_config.sources import (
    LEGACY_CONNECTION_SCHEMA,
    SAMPLE_WINDOW,
    SourceDeclaration,
)
from analytics_client_config.tables import SqlTable, sql_table

# An identifier as written unquoted, which Snowflake reads uppercase.
_NAME = r"[A-Za-z_][A-Za-z0-9_$]*"
_ANCHORED = f"^{_NAME}$"
_REQUIRED = ("database", "schema", "warehouse", "history_start", "tables")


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


def _parse(source: Reader, rules: Rules) -> SnowflakeConnection:
    source.only(*_REQUIRED[:-1], "schedule", "tables")
    name = re.compile(_NAME)
    return SnowflakeConnection(
        database=source.text("database", name),
        schema=source.text("schema", name),
        warehouse=source.text("warehouse", name),
        history_start=source.day("history_start"),
        schedule=rules.schedule(source),
        tables=tables(source, sql_table),
    )


def _schema(rules: Rules) -> Schema:
    return object_schema(
        {
            "database": text_schema(
                _ANCHORED,
                "The database to read, or the database a data share is mounted as.",
            ),
            "schema": text_schema(_ANCHORED, "The schema to read tables from."),
            "warehouse": text_schema(_ANCHORED, "The warehouse that runs the reads."),
            "history_start": day_schema(
                "The first day windowed tables load, in the reporting time zone."
            ),
            "schedule": schedule_schema(rules),
            "tables": TABLES_SCHEMA,
        },
        _REQUIRED,
        empty=False,
    )


SOURCE = SourceDeclaration(
    name="snowflake",
    connector="snowflake",
    lane="daily",
    parse=_parse,
    schema=_schema,
    takes_connections=True,
    windowed=True,
    legacy_raw_schemas=(LEGACY_CONNECTION_SCHEMA,),
    sample={
        "heap": {
            "database": "HEAP_SHARE",
            "schema": "main",
            "warehouse": "LOADING",
            **SAMPLE_WINDOW,
            "tables": {
                "users": None,
                "all_events": {"window_column": "time", "primary_key": ["event_id"]},
            },
        }
    },
)
