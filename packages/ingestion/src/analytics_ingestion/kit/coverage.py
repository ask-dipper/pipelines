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
previous record; the next run publishes its own. A record only moves forward:
what was complete stays complete, so a rerun of an older window changes
nothing.

A dlt load is not one transaction on DuckLake or Snowflake, and each source
loads its own dataset, so the record is written in its own transaction after
the load instead of inside it.
"""

import re
from datetime import UTC, datetime

from dlt.pipeline.pipeline import Pipeline

SCHEMA = "pipelines"
TABLE = "coverage"
# Column name to (SQL type, description). The types read the same on DuckDB,
# DuckLake and Snowflake.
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
        "UTC instant the row was last written, after the load it describes.",
    ),
}
SOURCE = re.compile(r"[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)?")


def publish(pipeline: Pipeline, source: str, complete_until: datetime) -> None:
    """Record that ``source`` is complete until ``complete_until``, in the
    warehouse ``pipeline`` loads. Call it after the loads the claim describes."""
    if not SOURCE.fullmatch(source):
        raise ValueError(f"{source!r} is not a coverage source name")
    if complete_until.utcoffset() is None:
        raise ValueError(f"Coverage of {source} needs a time with a time zone")
    if pipeline.has_pending_data:
        raise ValueError(
            f"{pipeline.pipeline_name} has a pending load package; "
            f"coverage of {source} would claim data that has not loaded"
        )
    until = complete_until.astimezone(UTC)
    declared = ", ".join(
        f"{name} {kind} not null" for name, (kind, _) in COLUMNS.items()
    )
    with pipeline.sql_client() as client, client.with_alternative_dataset_name(SCHEMA):
        table = client.make_qualified_table_name(TABLE)
        _ = client.execute_sql(
            f"create schema if not exists {client.fully_qualified_dataset_name()}"
        )
        _ = client.execute_sql(f"create table if not exists {table} ({declared})")
        now = datetime.now(UTC)
        with client.begin_transaction():
            _ = client.execute_sql(
                f"update {table} set complete_until = %s, recorded_at = %s "
                "where source = %s and complete_until < %s",
                until,
                now,
                source,
                until,
            )
            _ = client.execute_sql(
                f"insert into {table} (source, complete_until, recorded_at) "
                f"select %s, %s, %s where not exists "
                f"(select 1 from {table} where source = %s)",
                source,
                until,
                now,
                source,
            )
