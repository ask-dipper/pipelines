"""Delete one table a connection no longer lists (ADR 0071).

A BigQuery or Snowflake table, or a Google Sheets tab, taken out of a
connection's ``tables`` in client.yaml stops loading and keeps its table, so
a mistake costs nothing. A person, or a tool such as Dipper, starts
``source_table_drop`` with the ``table``'s name,
``<source>.<connection>.<table>``, to delete it. The job works out the
dataset, ``raw_<source>_<connection>``, and deletes that one table, the listing of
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
from typing import cast

import dagster as dg
from analytics_client_config import ClientConfig, load, renames_for_source
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, STARTABLE, WORK_LANE
from pydantic import Field

from analytics_ingestion.kit.dagster import active_runs
from analytics_ingestion.kit.drop import DropFailed, drop_table, table_hints
from analytics_ingestion.kit.migrated_schema import restore_migrated_schema
from analytics_ingestion.kit.runtime import dataset_name, target, target_name
from analytics_ingestion.kit.sql import KEYS_OF, KEYS_SUFFIX
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.kit.windowed import pipeline as windowed_pipeline
from analytics_ingestion.registry import default_registry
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


def connections(
    config: ClientConfig, env: Mapping[str, str]
) -> dict[str, dict[str, WindowedSource]]:
    """Every connection client.yaml lists whose block lists its ``tables``,
    by source and then by name, discovered from source declarations."""
    found: dict[str, dict[str, WindowedSource]] = {}
    for decl in default_registry().declarations.values():
        if not decl.lists_tables:
            continue
        listed = cast(Mapping[str, object], config.sources.raw(decl.name) or {})
        found[decl.name] = {name: decl.loader(config, env, name) for name in listed}
    return found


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
    listed = connections(load(env), env).get(kind)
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
    # A connection never loaded has nothing to drop, and its pipeline would
    # create the local DuckDB file.
    if target(env, target_name(source.name)).existing() is None:
        return left(source, table, {}), []
    pipeline = windowed_pipeline(source.name, env)
    restore_migrated_schema(pipeline, renames_for_source(source.name, load(env)))
    names = left(source, table, table_hints(pipeline, f"{table}{KEYS_SUFFIX}"))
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
    except (DropFailed, OSError, ValueError) as error:
        raise dg.Failure(str(error)) from None
    assets = _wipe(context.instance, source, names)
    dataset = dataset_name(source.name)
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
