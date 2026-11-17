"""Published coverage: how far each source's data is known to be complete.

``pipelines.coverage`` sits in the warehouse beside the raw data, with one row
per source. ``complete_until`` means every change the source made before that
instant is loaded. It is not the newest row's time or the time a run finished:

* A load that reads a source in full claims the instant its read started.
* A load that reads a window of change times claims the window's end, less
  any lag the source needs before a change can be read.
* A load of whole days claims the end of the last day it holds in full, and
  never more than the instant its read started.

A source publishes only after the loads the claim describes have completed,
and ``publish`` refuses while a load package is pending, so a record never
claims data that is not there. A run that fails after its load leaves the
previous record; the next run publishes its own. A source's row only moves
forward: what was complete stays complete, so a rerun of an older window
changes nothing.

A dlt load is not one transaction on DuckLake or Snowflake, and each source
loads its own dataset, so the record is written after the load instead of
inside it.

Sources publish at the same time, and DuckLake refuses concurrent updates of
one table. So each publish only appends a row to ``pipelines.coverage_records``,
and ``pipelines.coverage`` is a view of the furthest claim per source. Appends
never conflict, and the view cannot move backwards.
"""

import re
from datetime import UTC, date, datetime
from typing import Any

from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.destinations.sql_client import SqlClientBase
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.window import complete_until

SCHEMA = "pipelines"
TABLE = "coverage"
RECORDS = "coverage_records"
# Column name to (SQL type, description). The types read the same on DuckDB,
# DuckLake and Snowflake. The view and the records share these columns.
COLUMNS = {
    "source": (
        "varchar",
        (
            "The source the row describes, such as shopify.orders: the system, "
            "then what is loaded from it when the system has several sources."
        ),
    ),
    "complete_until": (
        "timestamp with time zone",
        "UTC instant. Every change the source made before it is loaded.",
    ),
    "recorded_at": (
        "timestamp with time zone",
        "UTC instant the source last published, after the load it describes.",
    ),
}
SOURCE = re.compile(r"[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)?")


def publish(
    pipeline: Pipeline, source: str, complete_until: datetime, *, schema: str = SCHEMA
) -> None:
    """Record that ``source`` is complete until ``complete_until``, in the
    warehouse ``pipeline`` loads. Call it after the loads the claim describes.
    Only ``kit.coverage_check`` names another ``schema``."""
    if not SOURCE.fullmatch(source):
        raise ValueError(f"{source!r} is not a coverage source name")
    if complete_until.utcoffset() is None:
        raise ValueError(f"Coverage of {source} needs a time with a time zone")
    if pipeline.has_pending_data:
        raise ValueError(
            f"{pipeline.pipeline_name} has a pending load package; "
            f"coverage of {source} would claim data that has not loaded"
        )
    row = (source, complete_until.astimezone(UTC), datetime.now(UTC))
    with pipeline.sql_client() as client, client.with_alternative_dataset_name(schema):
        records = client.make_qualified_table_name(RECORDS)
        insert = f"insert into {records} ({', '.join(COLUMNS)}) values (%s, %s, %s)"
        try:
            _ = client.execute_sql(insert, *row)
        except DestinationUndefinedEntity:
            _create(client, records)
            _ = client.execute_sql(insert, *row)


def publish_days(
    pipeline: Pipeline,
    source: str,
    covered: date | None,
    zone: str,
    *,
    started: datetime,
) -> None:
    """Publish a source of whole days in ``zone`` that holds every day through
    ``covered`` after a read that began at ``started``
    (``kit.window.complete_until``). Nothing when no day is covered yet."""
    if covered is not None:
        publish(pipeline, source, complete_until(started, covered, zone))


def _create(client: SqlClientBase[Any], records: str) -> None:  # pyright: ignore[reportExplicitAny]  # dlt types the native connection as Any.
    """The schema, the records table and the view, on a warehouse's first
    publish. Every statement tolerates another source creating it first."""
    declared = ", ".join(
        f"{name} {kind} not null" for name, (kind, _) in COLUMNS.items()
    )
    view = client.make_qualified_table_name(TABLE)
    for statement in (
        f"create schema if not exists {client.fully_qualified_dataset_name()}",
        f"create table if not exists {records} ({declared})",
        (
            f"create view if not exists {view} as select source, "
            "max(complete_until) as complete_until, "
            f"max(recorded_at) as recorded_at from {records} group by source"
        ),
    ):
        _ = client.execute_sql(statement)
