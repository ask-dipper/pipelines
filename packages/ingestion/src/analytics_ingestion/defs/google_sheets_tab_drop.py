"""Delete the table one Google Sheets tab loaded (ADR 0068).

A tab taken out of client.yaml stops loading and keeps its table, so a
mistake costs nothing. A person, or a tool such as Dipper, starts
``google_sheets_tab_drop`` with the ``tab``'s name, ``<connection>.<table>``,
to delete it. The job works out the dataset, ``raw_<connection>``, and
deletes that one table, what dlt remembers of it and its asset's
materializations. It takes no dataset and no SQL (ADR 0061). It refuses a
name that isn't one, a connection client.yaml doesn't list under
``google_sheets``, a table a listed tab still loads into, and a connection
a run of whose load is queued or running. Run again, it finds nothing and
says so. ``source_drop`` deletes a whole connection once it is off.
"""

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass

import dagster as dg
from analytics_client_config import load
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, STARTABLE, WORK_LANE
from pydantic import Field

from analytics_ingestion.google_sheets.source import SOURCE
from analytics_ingestion.kit.dagster import active_runs
from analytics_ingestion.kit.drop import DropFailed, drop_table
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.sql import dataset_name
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.source_data import resource_tag

JOB_NAME = "google_sheets_tab_drop"
MAX_SECONDS = 600
NAME = re.compile(r"([a-z][a-z0-9_]{0,79})\.([a-z][a-z0-9_]{0,79})")
# What a run reports: the table it looked for, and what it deleted.
METADATA = ("tab", "dataset", "table", "dropped", "assets")


class SheetTabDropConfig(dg.Config):
    """Which tab's table to delete."""

    tab: str = Field(
        description=(
            "The tab's name, <connection>.<table>: its Google Sheets "
            "connection and the table it loaded into, such as catalog.products."
        )
    )


@dataclass(frozen=True)
class Tab:
    """One tab's table: its connection and the table's name."""

    connection: str
    table: str

    @property
    def source(self) -> str:
        return f"{SOURCE}.{self.connection}"

    @property
    def dataset(self) -> str:
        return dataset_name(self.connection)


def refusal(
    instance: dg.DagsterInstance, env: Mapping[str, str], name: str
) -> Tab | str:
    """The tab ``name`` names, or why its table may not be dropped now."""
    found = NAME.fullmatch(name)
    if found is None:
        return f"{name!r} is not a tab's name; write <connection>.<table>."
    tab = Tab(found[1], found[2])
    connection = load(env).sources.google_sheets.get(tab.connection)
    if connection is None:
        return (
            f"client.yaml lists no Google Sheets connection {tab.connection}. "
            f"To delete what a connection turned off loaded, drop {tab.source}."
        )
    if any(listed.table == tab.table for listed in connection.sheets):
        return (
            f"client.yaml still lists a tab that loads {name}; take the tab "
            "out, then drop its table."
        )
    runs = active_runs(instance, tags={EXCLUSIVE_RESOURCE: resource_tag(tab.source)})
    if runs:
        return (
            f"A run of {tab.source} is queued or running (run {runs[0].run_id}); "
            "drop the table once that ends."
        )
    return tab


def drop(env: Mapping[str, str], tab: Tab) -> bool:
    """Delete ``tab``'s table; False when there was none."""
    where = target(env, tab.connection)
    # On the local target a connection never loaded has no DuckDB file;
    # opening one would create it.
    if where.warehouse is None and not where.duckdb_path.is_file():
        return False
    return drop_table(where.source_pipeline(tab.dataset), tab.table)


def _wipe(instance: dg.DagsterInstance, tab: Tab) -> list[str]:
    """Forget the materializations of ``tab``'s asset."""
    key = dg.AssetKey(["raw", SOURCE, tab.connection, tab.table])
    if not instance.has_asset_key(key):
        return []
    instance.wipe_assets([key])
    return [key.to_user_string()]


@dg.op(
    description="Delete the table a Google Sheets tab loaded.",
    out=dg.Out(dg.Nothing),
)
def drop_sheet_tab(
    context: dg.OpExecutionContext, config: SheetTabDropConfig
) -> dg.Output[None]:
    try:
        tab = refusal(context.instance, os.environ, config.tab.strip())
        if isinstance(tab, str):
            raise dg.Failure(tab)
        dropped = drop(os.environ, tab)
    except (DropFailed, ConfigurationError, OSError, ValueError) as error:
        raise dg.Failure(str(error)) from None
    assets = _wipe(context.instance, tab)
    context.log.info(
        "Dropped %s.%s: %s, %d assets", tab.dataset, tab.table, dropped, len(assets)
    )
    return dg.Output(
        None,
        metadata={
            "tab": dg.MetadataValue.text(f"{tab.connection}.{tab.table}"),
            "dataset": dg.MetadataValue.text(tab.dataset),
            "table": dg.MetadataValue.text(tab.table),
            "dropped": dg.MetadataValue.bool(dropped),
            "assets": dg.MetadataValue.json(assets),
        },
    )


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[drop_sheet_tab]),
    description=(
        "Delete the table one Google Sheets tab loaded, named "
        "<connection>.<table>: the table, what dlt remembers of it and its "
        "asset's materializations. Refuses a connection client.yaml doesn't "
        "list under google_sheets, a table a listed tab still loads into, "
        "and a connection with a run queued or running. Run again, it finds "
        "nothing to drop and says so."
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
