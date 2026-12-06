"""BigQuery tables for one window (ADR 0058): a SQL read of each table.

``source(name, connection)`` is the source of one client.yaml connection: the
tables of one BigQuery dataset, read with the service account in the
settings file ``bigquery_<name>.json`` and loaded into ``raw_bigquery_<name>``. Its
name is ``bigquery.<name>``, as client.yaml lists it. It imports no
orchestrator and keeps no cursor; callers use ``kit.windowed.load``.

Each table is read by ``kit.sql``, through dlt's ``sql_database`` and the
``sqlalchemy-bigquery`` driver: a table with a ``window_column`` is
windowed, merged on its primary key and pruned by its ``<table>_keys``
snapshot; any other table is a snapshot, replaced by each read or, with
``keep_history``, kept beside the earlier ones.

The engine uses only the supplied service account and billing project,
never generic Google credentials, and the query cache is off. Query cost is
not capped here.
"""

from collections.abc import Mapping
from datetime import datetime

import sqlalchemy as sa
from analytics_client_config import BigQueryConnection
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.sql_database.schema_types import TypeEngineAny
from google.cloud import bigquery

from analytics_ingestion.bigquery.source_declaration import SETTINGS as BIGQUERY
from analytics_ingestion.kit import sql, windowed
from analytics_ingestion.kit.google import service_account_credentials
from analytics_ingestion.kit.runtime import dataset_name, target, target_name
from analytics_ingestion.kit.settings_file import json_value

SOURCE = "bigquery"
SCOPE = "https://www.googleapis.com/auth/bigquery"


def source(
    name: str, connection: BigQueryConnection, time_zone: str
) -> windowed.WindowedSource:
    """Connection ``name``'s tables, as its client.yaml block lists them; a
    date window column reads days of ``time_zone``, the reporting time zone."""
    relation = f"{connection.project}.{connection.dataset}"
    tables = connection.tables

    def pipeline(env: Mapping[str, str]) -> Pipeline:
        # The scope keeps another project or dataset from sharing its state.
        return target(env, target_name(f"{SOURCE}.{name}")).source_pipeline(
            dataset_name(f"{SOURCE}.{name}"), scope=relation
        )

    def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        engine, schema = connect(env, name, connection)
        return sql.read_tables(
            sql.Database(engine, schema, _instant), tables, (start, end), time_zone
        )

    label = f"{SOURCE}.{name}"
    manifest = sql.manifest(label, tables, relation)
    return windowed.WindowedSource(label, manifest, pipeline, read)


def connect(
    env: Mapping[str, str], name: str, connection: BigQueryConnection
) -> tuple[sa.Engine, str]:
    """The engine that reads connection ``name``, and the schema its tables
    are in. Settings fail before any query."""
    info = json_value(BIGQUERY.connection(name).read(env), "service_account")
    engine = engine_from_info(connection.billing_project, connection.location, info)
    return engine, f"{connection.project}.{connection.dataset}"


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
