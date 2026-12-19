"""Delete what a source turned off left behind (ADR 0061).

A source turned off keeps its raw data, dlt's state and its coverage, so a
source turned on again would resume rather than start over. A person, or a
tool such as Dipper, starts ``source_drop`` with the ``source``'s name: a
source of the toolkit's (``klaviyo``), a named SQL connection
(``bigquery.<name>`` or ``snowflake.<name>``), or a client pipe the client
repository has or once had. The job deletes the raw dataset, the toolkit's
staging views of it, dlt's state, the source's coverage records and its assets'
materializations;
for a pipe also its check scratch ``check_<name>``; on the local target the
source's DuckDB file (``source_data``). It refuses a name it doesn't know, a
source client.yaml turns on, and a source a run of whose jobs is queued or
running. Run again, it finds nothing and says so.
"""

import os
import re
from collections.abc import Mapping

import dagster as dg
from analytics_client_config import ClientConfig, load
from analytics_client_config.pipe_repository import PipeFileError
from analytics_client_config.run_tags import DBT_PROJECT, WORK_LANE, startable_tags
from pydantic import Field

from analytics_ingestion import source_data
from analytics_ingestion.defs import source_check
from analytics_ingestion.defs.staging_ownership import check_project, project_state
from analytics_ingestion.kit.dagster import holder
from analytics_ingestion.kit.drop import DropFailed
from analytics_ingestion.source_data import Owned, owned, pipe_owned

JOB_NAME = "source_drop"
MAX_SECONDS = 1800
NAME = re.compile(r"[a-z][a-z0-9_]{0,79}(\.[a-z][a-z0-9_]{0,79})?")
# What a run reports: what it deleted, by kind.
METADATA = ("source", "datasets", "staging", "coverage", "state", "assets")


class SourceDropConfig(dg.Config):
    """Which source's data to delete."""

    source: str = Field(
        description=(
            "The source's name as client.yaml lists it, such as klaviyo or "
            "snowflake.<connection>, or a client pipe's name."
        )
    )


def _others(env: Mapping[str, str], config: ClientConfig) -> list[Owned]:
    """What each source and pipe client.yaml turns on owns."""
    found = [owned(env, name) for name in config.sources.enabled]
    found += [pipe_owned(name) for name in config.pipes]
    return [item for item in found if item is not None]


def _config_refusal(env: Mapping[str, str], what: Owned) -> str | None:
    config = load(env)
    if config.enabled(what.source) or (what.pipe and what.source in config.pipes):
        return f"client.yaml turns {what.source} on; turn it off, then drop it."
    for other in _others(env, config):
        if other.target == what.target or set(other.datasets) & set(what.datasets):
            return (
                f"{other.source}, which client.yaml turns on, writes where "
                f"{what.source} did; nothing is dropped."
            )
    return None


def _run_refusal(instance: dg.DagsterInstance, what: Owned) -> str | None:
    """Why a run of ``what`` stops the drop. The drop holds the dbt project's
    exclusive resource, not the source's, but the source is off, so nothing
    schedules its loads: one left queued or running is refused."""
    run = holder(instance, what.resource)
    if run is None and what.pipe:
        run = source_check.active_check(instance, what.source)
    if run is not None:
        return (
            f"A run of {what.source} is queued or running (run {run.run_id}); "
            "drop it once that ends."
        )
    return None


def refusal(
    instance: dg.DagsterInstance, env: Mapping[str, str], source: str
) -> Owned | str:
    """What ``source`` owns, or why it may not be dropped now."""
    if not NAME.fullmatch(source):
        return f"{source!r} is not a source name."
    what = owned(env, source)
    if what is None:
        return (
            f"{source} is no source the toolkit knows, nor a pipe the client "
            "repository has or had."
        )
    return _config_refusal(env, what) or _run_refusal(instance, what) or what


def wipe(instance: dg.DagsterInstance, what: Owned) -> list[str]:
    """Forget the materializations of ``what``'s assets."""
    prefix = list(what.assets)
    # The lookup is a SQL LIKE, where "_" in a name matches any character.
    keys = [
        key
        for key in instance.get_asset_keys(prefix=prefix)
        if list(key.path[: len(prefix)]) == prefix
        # A pipe owns its one asset; a source or connection, the tables
        # under its prefix. Named alike, one can be the other's prefix.
        and (len(key.path) == len(prefix)) == what.pipe
    ]
    if keys:
        instance.wipe_assets(keys)
    return sorted("/".join(key.path) for key in keys)


@dg.op(description="Delete a turned-off source's data.", out=dg.Out(dg.Nothing))
def drop_source(
    context: dg.OpExecutionContext, config: SourceDropConfig
) -> dg.Output[None]:
    try:
        what = refusal(context.instance, os.environ, config.source)
        if isinstance(what, str):
            raise dg.Failure(what)
        if not DBT_PROJECT.items() <= context.run.tags.items():
            raise dg.Failure("A source drop must hold the dbt_project resource.")
        checked = check_project(context.instance, os.environ, what)
        # The check may have queued. Re-evaluate the source before the first write.
        latest = refusal(context.instance, os.environ, config.source)
        if latest != what:
            raise dg.Failure(
                latest
                if isinstance(latest, str)
                else "Source ownership changed; retry."
            )
        if checked is not None and project_state(os.environ) != checked:
            raise dg.Failure(
                "The client project or settings changed during the check; retry."
            )
        dropped = source_data.drop_source(os.environ, what)
    except (
        DropFailed,
        PipeFileError,
        OSError,
        ValueError,
    ) as error:
        raise dg.Failure(str(error)) from None
    assets = wipe(context.instance, what)
    context.log.info(
        "Dropped %s: datasets %s, staging %s, %d coverage records, state %s, %d assets",
        what.source,
        dropped.datasets,
        dropped.staging,
        dropped.coverage,
        dropped.state,
        len(assets),
    )
    return dg.Output(
        None,
        metadata={
            "source": dg.MetadataValue.text(what.source),
            "datasets": dg.MetadataValue.json(dropped.datasets),
            "staging": dg.MetadataValue.json(dropped.staging),
            "coverage": dg.MetadataValue.int(dropped.coverage),
            "state": dg.MetadataValue.bool(dropped.state),
            "assets": dg.MetadataValue.json(assets),
        },
    )


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[drop_source]),
    description=(
        "Delete what a source turned off left: its raw dataset, the "
        "toolkit's staging views of it, dlt's state, its coverage records and "
        "its assets' materializations; for a client pipe also its check "
        "scratch. Refuses a name the toolkit doesn't know, a source client.yaml "
        "turns on, and a source with a run queued or running. Run again, it "
        "finds nothing to drop and says so."
    ),
    executor_def=dg.in_process_executor,
    tags={
        **startable_tags("maintenance"),
        **WORK_LANE,
        # Serialize with builds and other drops until all deletion is complete.
        **DBT_PROJECT,
        "dagster/max_retries": "0",
        "dagster/max_runtime": str(MAX_SECONDS),
    },
)


@dg.definitions
def defs() -> dg.Definitions:
    return dg.Definitions(jobs=[job])
