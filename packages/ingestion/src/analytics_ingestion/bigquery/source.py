"""BigQuery tables for one window (ADR 0058): a SQL read of each table.

``source(name, connection)`` is the source of one client.yaml connection: the
tables of one BigQuery dataset, read with the service account in the
settings file ``bigquery_<name>.json`` and loaded into ``raw_<name>``. Its
name is ``bigquery.<name>``, as client.yaml lists it. It imports no
orchestrator and keeps no cursor; callers use ``kit.windowed.load``.

dlt's ``sql_database`` does the work through the ``sqlalchemy-bigquery``
driver: it reflects each table's column types and streams the query result
in chunks. A table with a ``window_column`` is windowed: its query keeps the
rows where ``window_column >= start and window_column < end`` and they merge
on its primary key, so reading a window twice is harmless. Any other table
is a snapshot, read in full and replaced; with ``keep_history`` each read is
kept instead, its rows stamped with ``_snapshot_at``, the window's end, and
merged on it, so a read of the same window replaces only itself.

The engine uses only the supplied service account and billing project,
never generic Google credentials, and the query cache is off. Query cost is
not capped here.
"""

from collections.abc import Mapping
from datetime import UTC, date, datetime, time, timedelta

import sqlalchemy as sa
from analytics_client_config import BigQueryConnection, BigQueryTable
from dlt.common.schema.typing import TSchemaContract
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.sql_database import sql_database
from dlt.sources.sql_database.schema_types import SelectAny, TypeEngineAny
from google.cloud import bigquery

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.google import service_account_credentials
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.settings_file import json_value
from analytics_ingestion.settings_forms import BIGQUERY

SOURCE = "bigquery"
SCOPE = "https://www.googleapis.com/auth/bigquery"
CHUNK_SIZE = 1000
SNAPSHOT_AT = "_snapshot_at"


def dataset_name(name: str) -> str:
    """The raw dataset connection ``name`` loads."""
    return f"raw_{name}"


def source(name: str, connection: BigQueryConnection) -> windowed.WindowedSource:
    """Connection ``name``'s tables, as its client.yaml block lists them."""
    relation = f"{connection.project}.{connection.dataset}"
    tables = connection.tables

    def pipeline(env: Mapping[str, str]) -> Pipeline:
        # The scope keeps another project or dataset from sharing its state.
        return target(env, name).source_pipeline(dataset_name(name), scope=relation)

    def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        engine, schema = connect(env, name, connection)
        return read_tables(engine, schema, tables, (start, end))

    manifest = tuple(
        manifest_table(table, spec, relation) for table, spec in tables.items()
    )
    return windowed.WindowedSource(f"{SOURCE}.{name}", manifest, pipeline, read)


def manifest_table(name: str, spec: BigQueryTable, relation: str) -> windowed.Table:
    if spec.keep_history:
        about = (
            f"Every row of {relation}.{name} at each read, which {SNAPSHOT_AT} "
            "names; a read never replaces an earlier one."
        )
    elif spec.window_column is None:
        about = f"Every row of {relation}.{name}, replaced in full by each read."
    else:
        keys = ", ".join(spec.primary_key)
        about = (
            f"Rows of {relation}.{name} by {spec.window_column}, merged on {keys}. "
            "A row deleted at the source stays."
        )
    return windowed.Table(name, spec.primary_key, spec.window_column, about)


def connect(
    env: Mapping[str, str], name: str, connection: BigQueryConnection
) -> tuple[sa.Engine, str]:
    """The engine that reads connection ``name``, and the schema its tables
    are in. Settings fail before any query."""
    info = json_value(BIGQUERY.connection(name).read(env), "service_account")
    engine = engine_from_info(connection.billing_project, connection.location, info)
    return engine, f"{connection.project}.{connection.dataset}"


def read_tables(
    engine: sa.Engine,
    schema: str,
    tables: Mapping[str, BigQueryTable],
    window: tuple[datetime, datetime],
) -> DltSource:
    """One resource per table: windowed tables keep the rows in ``window``,
    snapshots every row. A table is reflected only when it is read."""

    def adapt(query: SelectAny, table: sa.Table) -> SelectAny:
        column = tables[table.name].window_column
        if column is None:
            return query
        if column not in table.c:
            raise ValueError(f"{schema}.{table.name} has no column {column}")
        start, end = bounds(table.c[column].type, *window)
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
        query_adapter_callback=adapt,
        type_adapter_callback=_instant,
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
            _ = keep_history(resource, window[1])
    return found


CONTRACT: TSchemaContract = {
    "tables": "evolve",
    "columns": "evolve",
    "data_type": "freeze",
}


def keep_history(resource: DltResource, read_at: datetime) -> DltResource:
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
    column: TypeEngineAny, start: datetime, end: datetime
) -> tuple[datetime | date, datetime | date]:
    """The window as values of ``column``'s type. A DATETIME, which has no
    time zone, and a DATE are read as UTC: a day is in the window when its
    midnight is."""
    start, end = start.astimezone(UTC), end.astimezone(UTC)
    if isinstance(column, sa.TIMESTAMP):
        return start, end
    if isinstance(column, sa.DateTime):
        return start.replace(tzinfo=None), end.replace(tzinfo=None)
    if isinstance(column, sa.Date):
        return _first_day_from(start), _first_day_from(end)
    raise ValueError(f"A window column must be a DATE, DATETIME or TIMESTAMP: {column}")


def _first_day_from(instant: datetime) -> date:
    day = instant.date()
    return day if instant.time() == time() else day + timedelta(days=1)


def _instant(sql_type: TypeEngineAny) -> TypeEngineAny:
    """BigQuery TIMESTAMP is an absolute instant; the driver reflects it naive."""
    if isinstance(sql_type, sa.TIMESTAMP):
        return sa.TIMESTAMP(timezone=True)
    return sql_type


def engine_from_info(
    billing_project: str, location: str, info: dict[str, object]
) -> sa.Engine:
    """Never use generic Google credentials or an implicit billing project."""
    credentials = service_account_credentials(info, SCOPE, "BigQuery")
    client = bigquery.Client(
        project=billing_project,
        credentials=credentials,
        location=location,
        default_query_job_config=bigquery.QueryJobConfig(use_query_cache=False),
    )
    # The BigQuery Storage client is not installed, so read through the REST
    # API rather than warn on every connection that it falls back to it.
    return sa.create_engine(
        "bigquery://?user_supplied_client=True",
        connect_args={"client": client, "prefer_bqstorage_client": False},
    )
