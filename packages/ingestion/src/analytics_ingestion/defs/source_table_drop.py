"""Delete one table a connection no longer lists (ADR 0071).

A BigQuery or Snowflake table, or a Google Sheets tab, taken out of a
connection's ``tables`` in client.yaml stops loading and keeps its table, so
a mistake costs nothing. A person, or a tool such as Dipper, starts
``source_table_drop`` with the ``table``'s name,
``<source>.<connection>.<table>``, to delete it. The job works out the
dataset, ``raw_<connection>``, and deletes that one table, the listing of
its keys when it was windowed, what dlt remembers of them and their assets'
materializations. It takes no dataset and no SQL (ADR 0061). It refuses a
name that isn't one, a source whose connections list no tables, a
connection client.yaml doesn't list, a table the connection still lists,
and a connection a run of whose load is queued or running. Run again, it
finds nothing and says so. ``source_drop`` deletes a whole connection once
it is off.
"""

import os
import re
from collections.abc import Mapping

import dagster as dg
from analytics_client_config import ClientConfig, load
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, STARTABLE, WORK_LANE
from analytics_client_config.sources import (
    bigquery as bigquery_config,
)
from analytics_client_config.sources import (
    google_sheets as google_sheets_config,
)
from analytics_client_config.sources import (
    snowflake as snowflake_config,
)
from pydantic import Field

from analytics_ingestion.bigquery import source as bigquery
from analytics_ingestion.google_sheets import source as google_sheets
from analytics_ingestion.kit.dagster import active_runs
from analytics_ingestion.kit.drop import DropFailed, drop_table, table_hints
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.sql import KEYS_OF, KEYS_SUFFIX, dataset_name
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.snowflake import source as snowflake
from analytics_ingestion.source_data import resource_tag

JOB_NAME = "source_table_drop"
MAX_SECONDS = 600
# As long as client.yaml allows: a table it loaded can always be named.
PART = r"[a-z][a-z0-9_]*"
NAME = re.compile(rf"({PART})\.({PART})\.({PART})")
# What a run reports: the table it looked for, and what it deleted.
METADATA = ("source", "dataset", "table", "dropped", "assets")


class SourceTableDropConfig(dg.Config):
    """Which table to delete."""

    table: str = Field(
        description=(
            "The table's name, <source>.<connection>.<table>: the source, "
            "its connection and the table that connection loaded, such as "
            "google_sheets.catalog.products."
        )
    )


def connections(config: ClientConfig) -> dict[str, dict[str, WindowedSource]]:
    """Every connection client.yaml lists whose block lists its ``tables``,
    by source and then by name. A source with such connections is added
    here, and nowhere else in this job."""
    sources = config.sources
    zone = config.reporting_time_zone
    return {
        bigquery.SOURCE: {
            name: bigquery.source(name, found)
            for name, found in sources.connections_of(bigquery_config.SOURCE).items()
        },
        snowflake.SOURCE: {
            name: snowflake.source(name, found)
            for name, found in sources.connections_of(snowflake_config.SOURCE).items()
        },
        google_sheets.SOURCE: {
            name: google_sheets.snapshot(name, tuple(found.tables.values()), zone)
            for name, found in sources.connections_of(
                google_sheets_config.SOURCE
            ).items()
        },
    }


def left(
    source: WindowedSource, table: str, held: Mapping[str, Mapping[str, object]]
) -> tuple[str, ...]:
    """What ``table`` left in the dataset: itself and, had it been windowed,
    the listing of its keys. ``held`` is each table the dataset holds with
    its hints. A table that only carries the name of the listing is not
    one: neither a table ``source`` lists, nor one the dataset holds that
    doesn't say it lists ``table``'s keys, which goes when it is named."""
    keys = f"{table}{KEYS_SUFFIX}"
    listed = {found.name for found in source.tables}
    lists = held.get(keys, {KEYS_OF: table}).get(KEYS_OF) == table
    return (table, keys) if keys not in listed and lists else (table,)


def refusal(
    instance: dg.DagsterInstance, env: Mapping[str, str], name: str
) -> tuple[WindowedSource, str] | str:
    """The connection and table ``name`` names, or why the table may not be
    dropped now."""
    found = NAME.fullmatch(name)
    if found is None:
        return f"{name!r} is not a table's name; write <source>.<connection>.<table>."
    kind, connection, table = found.groups()
    listed = connections(load(env)).get(kind)
    if listed is None:
        return f"{kind} lists no tables in client.yaml, so it has none to drop."
    source = listed.get(connection)
    if source is None:
        return (
            f"client.yaml lists no {kind}.{connection}. To delete what a "
            f"connection turned off loaded, drop {kind}.{connection}."
        )
    if table in {each.name for each in source.tables}:
        return f"client.yaml still lists {name}; take the table out, then drop it."
    runs = active_runs(instance, tags={EXCLUSIVE_RESOURCE: resource_tag(source.name)})
    if runs:
        return (
            f"A run of {source.name} is queued or running (run {runs[0].run_id}); "
            "drop the table once that ends."
        )
    return source, table


def drop(
    env: Mapping[str, str], source: WindowedSource, table: str
) -> tuple[tuple[str, ...], list[str]]:
    """Delete ``table`` and the listing of its keys: what it left, and the
    tables of those there were."""
    connection = source.name.partition(".")[2]
    where = target(env, connection)
    # On the local target a connection never loaded has no DuckDB file;
    # opening one would create it.
    if where.warehouse is None and not where.duckdb_path.is_file():
        return left(source, table, {}), []
    pipeline = source.pipeline(env)
    names = left(source, table, table_hints(pipeline))
    return names, [name for name in names if drop_table(pipeline, name)]


def _wipe(
    instance: dg.DagsterInstance, source: WindowedSource, names: tuple[str, ...]
) -> list[str]:
    """Forget the materializations of the assets of tables ``names``."""
    prefix = ["raw", *source.name.split(".")]
    keys = [
        key
        for key in (dg.AssetKey([*prefix, name]) for name in names)
        if instance.has_asset_key(key)
    ]
    if keys:
        instance.wipe_assets(keys)
    return [key.to_user_string() for key in keys]


@dg.op(
    description="Delete one table a connection no longer lists.",
    out=dg.Out(dg.Nothing),
)
def drop_source_table(
    context: dg.OpExecutionContext, config: SourceTableDropConfig
) -> dg.Output[None]:
    try:
        found = refusal(context.instance, os.environ, config.table.strip())
        if isinstance(found, str):
            raise dg.Failure(found)
        source, table = found
        names, dropped = drop(os.environ, source, table)
    except (DropFailed, ConfigurationError, OSError, ValueError) as error:
        raise dg.Failure(str(error)) from None
    assets = _wipe(context.instance, source, names)
    dataset = dataset_name(source.name.partition(".")[2])
    context.log.info(
        "Dropped %s of %s.%s, %d assets", dropped, dataset, table, len(assets)
    )
    return dg.Output(
        None,
        metadata={
            "source": dg.MetadataValue.text(source.name),
            "dataset": dg.MetadataValue.text(dataset),
            "table": dg.MetadataValue.text(table),
            "dropped": dg.MetadataValue.json(dropped),
            "assets": dg.MetadataValue.json(assets),
        },
    )


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[drop_source_table]),
    description=(
        "Delete one table a connection no longer lists, named "
        "<source>.<connection>.<table>: the table, the listing of its keys "
        "when it was windowed, what dlt remembers of them and their assets' "
        "materializations. Refuses a source whose connections list no "
        "tables, a connection client.yaml doesn't list, a table the "
        "connection still lists, and a connection with a run queued or "
        "running. Run again, it finds nothing to drop and says so."
    ),
    executor_def=dg.in_process_executor,
    tags={
        **STARTABLE,
        **WORK_LANE,
        # One drop at a time; the connection's own loads are refused, not queued.
        EXCLUSIVE_RESOURCE: JOB_NAME.replace("_", "-"),
        "dagster/max_retries": "0",
        "dagster/max_runtime": str(MAX_SECONDS),
    },
)


@dg.definitions
def defs() -> dg.Definitions:
    return dg.Definitions(jobs=[job])
