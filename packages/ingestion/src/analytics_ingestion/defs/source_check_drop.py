"""Drop the scratch dataset a check of a client's pipe left (ADR 0061).

``source_check`` loads a sample of a draft pipe into ``check_<name>`` and
leaves it there to be looked at. A person, or a tool that checks drafts for
one, starts ``source_check_drop`` with the pipe's ``name`` to delete that
dataset (``client_pipes.check.drop_check``). It refuses while a
``source_check`` of that name is queued or running, whose sample it would
delete under it. Run again, it finds nothing and says so. The job registers
where ``source_check`` does: only where ``ANALYTICS_CLIENT_REPO`` names the
client repository.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config.run_tags import CHECK_LANE, STARTABLE
from pydantic import Field

from analytics_ingestion.client_pipes.check import dataset_name, drop_check
from analytics_ingestion.client_pipes.pipe import NAME
from analytics_ingestion.client_pipes.repository import REPO_VARIABLE
from analytics_ingestion.defs import source_check
from analytics_ingestion.kit.dagster import active_runs, run_setting
from analytics_ingestion.kit.drop import DropFailed

JOB_NAME = "source_check_drop"
MAX_SECONDS = 300
# What a run reports: the dataset, and whether it was there to drop.
METADATA = ("dataset", "dropped")


class SourceCheckDropConfig(dg.Config):
    """Which check's scratch dataset to drop."""

    name: str = Field(
        description=(
            "The pipe's name, as source_check was given it: its scratch "
            "dataset check_<name> is dropped. Lowercase letters, digits and "
            "underscores."
        )
    )


def refusal(instance: dg.DagsterInstance, name: str) -> str | None:
    """Why ``name``'s scratch may not be dropped now, or None."""
    if not NAME.fullmatch(name):
        return (
            f"{name!r} is not a pipe name: lowercase letters, digits and "
            "underscores, starting with a letter, at most 40 characters."
        )
    for run in active_runs(instance, job=source_check.JOB_NAME):
        if run_setting(run, "check_source_draft", "name") == name:
            return (
                f"A {source_check.JOB_NAME} of {name} is queued or running "
                f"(run {run.run_id}); drop its scratch once it ends."
            )
    return None


@dg.op(
    description="Drop a pipe check's scratch dataset.",
    out=dg.Out(dg.Nothing),
)
def drop_source_check(
    context: dg.OpExecutionContext, config: SourceCheckDropConfig
) -> dg.Output[None]:
    refused = refusal(context.instance, config.name)
    if refused is not None:
        raise dg.Failure(refused)
    dataset = dataset_name(config.name)
    try:
        dropped = drop_check(os.environ, config.name)
    except (DropFailed, ValueError) as error:
        raise dg.Failure(str(error)) from None
    said = "Dropped %s" if dropped else "%s was not there; nothing to drop"
    context.log.info(said, dataset)
    return dg.Output(
        None,
        metadata={
            "dataset": dg.MetadataValue.text(dataset),
            "dropped": dg.MetadataValue.bool(dropped),
        },
    )


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[drop_source_check]),
    description=(
        "Drop the scratch dataset check_<name> that source_check loaded a "
        "draft pipe's sample into, and everything in it. Touches nothing "
        "else: never the pipe's own dataset. Refuses while a source_check of "
        "that name is queued or running. Run again, it finds nothing to drop "
        "and says so."
    ),
    executor_def=dg.in_process_executor,
    tags={
        **STARTABLE,
        **CHECK_LANE,
        "dagster/max_retries": "0",
        "dagster/max_runtime": str(MAX_SECONDS),
    },
)


def build_definitions(env: Mapping[str, str]) -> dg.Definitions:
    """The job registers only where the client repository is mounted."""
    if not env.get(REPO_VARIABLE, "").strip():
        return dg.Definitions()
    return dg.Definitions(jobs=[job])


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(os.environ)
