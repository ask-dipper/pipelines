"""Dry runs of the loader's own SQL, including the driver's bound parameters."""

from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from typing import cast

from analytics_client_config import ClientConfig, SqlWindowedTable
from analytics_client_config.sources.bigquery import SOURCE
from google.cloud import bigquery
from google.cloud.bigquery.table import RowIterator

from analytics_ingestion.bigquery.source import (
    BIGQUERY,
    client_from_info,
    instant,
    query_engine,
)
from analytics_ingestion.kit import sql
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.settings_file import json_value

ACCURACY = ("PRECISE", "UPPER_BOUND", "LOWER_BOUND", "UNKNOWN")
FIELDS = (
    "connection",
    "table",
    "read",
    "start",
    "end",
    "time_zone",
    "data",
    "keys",
)


def _dry_run(job: bigquery.QueryJob) -> bool:
    properties = json_object(cast(object, vars(job).get("_properties"))) or {}
    config = json_object(properties.get("configuration")) or {}
    return config.get("dryRun") is True


def _estimate(job: bigquery.QueryJob) -> dict[str, object]:
    # The pinned client exposes total_bytes_processed, but not its accuracy.
    # Its to_api_repr is the request, not the statistics returned by Google.
    props = json_object(cast(object, vars(job).get("_properties"))) or {}
    stats = json_object(props.get("statistics")) or {}
    query = json_object(stats.get("query")) or {}
    accuracy = query.get("totalBytesProcessedAccuracy")
    count: object = job.total_bytes_processed
    return {
        "bytes": count if isinstance(count, int) and count >= 0 else None,
        "accuracy": accuracy if accuracy in ACCURACY else None,
    }


class DryRuns:
    """The two client methods used by the BigQuery dialect. No execution path.

    The DB-API converts SQLAlchemy placeholders and builds the exact same
    typed parameters as a real load. Only then do we submit a dry run.
    """

    def __init__(self, client: bigquery.Client) -> None:
        self.client = client
        self.get_table = client.get_table
        self.scans: list[dict[str, object]] = []
        self.dates: tuple[str, str] | None = None

    def query_and_wait(
        self, query: str, *, job_config: bigquery.QueryJobConfig, page_size: int | None
    ) -> RowIterator:
        del page_size
        params = job_config.query_parameters
        if len(params) == 2:
            days = [
                str(param.value)
                for param in params
                if isinstance(param, bigquery.ScalarQueryParameter)
                and param.type_ == "DATE"
            ]
            if len(days) == 2:
                self.dates = days[0], days[1]
        job_config.dry_run = True
        job_config.use_query_cache = False
        job = self.client.query(query, job_config=job_config)
        if not _dry_run(job):
            raise ValueError("A dry run could not be verified")
        self.scans.append(_estimate(job))
        # DB-API needs an iterator for the column hints. A verified dry run's
        # result is an empty iterator; it has no job ID or remote rows.
        return job.result()


def preview(
    config: ClientConfig,
    env: Mapping[str, str],
    target: tuple[str, str],
    window: tuple[datetime, datetime],
) -> dict[str, object]:
    name, table = target
    start, end = window
    if start.utcoffset() is None or end.utcoffset() is None or start >= end:
        raise ValueError("Expected increasing bounds with UTC offsets")
    start, end = start.astimezone(UTC), end.astimezone(UTC)
    connection = config.sources.connections_of(SOURCE).get(name)
    if connection is None or table not in connection.tables:
        raise ValueError("Choose a configured BigQuery connection and table")
    spec = connection.tables[table]
    zone = config.reporting_time_zone
    info = json_value(BIGQUERY.connection(name).read(env), "service_account")
    client = client_from_info(connection.billing_project, connection.location, info)
    dry = DryRuns(client)
    schema = f"{connection.project}.{connection.dataset}"
    engine = query_engine(dry)
    database = sql.Database(engine, schema, instant)
    windowed = isinstance(spec, SqlWindowedTable)
    keys = windowed and spec.prune_deletes
    try:
        source = sql.read_tables(database, {table: spec}, (start, end), zone)
        for resource in source.resources.values():
            for _ in cast(Iterable[object], resource):
                raise ValueError("Unexpected rows in dry run")
    finally:
        engine.dispose()
        client.close()
    if len(dry.scans) != (2 if keys else 1):
        raise ValueError("Incomplete scan estimate")
    first, last = dry.dates or (start.isoformat(), end.isoformat())
    return {
        "connection": name,
        "table": table,
        "read": "window" if windowed else "snapshot",
        "time_zone": zone if dry.dates else "UTC",
        "start": first if windowed else None,
        "end": last if windowed else None,
        "data": dry.scans[0],
        "keys": dry.scans[1] if keys else None,
    }
