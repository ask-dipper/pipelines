"""Drop the scratch namespace a check of a dbt draft built in (ADR 0061).

``dbt_check`` builds a draft into ``<environment>_check_<name>`` and leaves
it there. A person, or a tool that checks drafts for one, starts
``dbt_check_drop`` with the check's ``name`` to drop every schema of that
namespace: its staging, intermediate, marts, seeds, snapshots and test
failures. The schemas come from the toolkit's naming (``dbt/macros/drops.sql``,
run on the client's project at its latest commit), never from the caller.
It refuses while a ``dbt_check`` of that name is queued or running, whose
build it would delete under it. Run again, it finds nothing and says so.
"""

import os
import tempfile
from collections.abc import Mapping
from pathlib import Path

import dagster as dg
from analytics_client_config.run_tags import CHECK_LANE, STARTABLE
from pydantic import Field

from analytics_transformations.active_runs import active_runs, run_setting
from analytics_transformations.client_project import ProjectError, client_project
from analytics_transformations.dbt_runs import Where, run_operation
from analytics_transformations.defs import dbt_check

JOB_NAME = "dbt_check_drop"
MACRO = "analytics_drop_namespace"
# The line the drop macros print for each schema or relation they drop.
DROPPED = "analytics-dropped "
# What a run reports: the namespace, and each schema dropped from it.
METADATA = ("namespace", "dropped")


class CheckDropConfig(dg.Config):
    """Which check's scratch namespace to drop."""

    name: str = Field(
        description=(
            "The check's name, as dbt_check was given it: every schema of its "
            "scratch namespace <environment>_check_<name> is dropped."
        )
    )


def dropped(output: str) -> list[str]:
    """What a drop macro says it dropped, in order."""
    found: list[str] = []
    for line in output.splitlines():
        _, marked, name = line.partition(DROPPED)
        if marked and name.strip():
            found.append(name.strip())
    return found


def drop_namespace(env: Mapping[str, str], namespace: str) -> list[str]:
    """Drop every schema of ``namespace``; the ones there were to drop."""
    with (
        client_project(env) as project,
        tempfile.TemporaryDirectory(prefix="dbt-drop-") as folder,
    ):
        where = Where(project.path, namespace, Path(folder))
        return dropped(run_operation(project.environment(env), MACRO, {}, where))


def refusal(instance: dg.DagsterInstance, name: str) -> str | None:
    """Why ``name``'s scratch may not be dropped now, or None."""
    for run in active_runs(instance, dbt_check.JOB_NAME):
        if run_setting(run, "check_dbt_draft", "name") == name:
            return (
                f"A {dbt_check.JOB_NAME} of {name} is queued or running "
                f"(run {run.run_id}); drop its scratch once it ends."
            )
    return None


@dg.op(
    description="Drop every schema of a dbt check's scratch namespace.",
    out=dg.Out(dg.Nothing),
)
def drop_dbt_check(
    context: dg.OpExecutionContext, config: CheckDropConfig
) -> dg.Output[None]:
    try:
        namespace = dbt_check.scratch_namespace(os.environ, config.name)
    except ValueError as error:
        raise dg.Failure(str(error)) from None
    refused = refusal(context.instance, config.name)
    if refused is not None:
        raise dg.Failure(refused)
    try:
        schemas = drop_namespace(os.environ, namespace)
    except (ProjectError, RuntimeError) as error:
        raise dg.Failure(str(error)) from None
    context.log.info("Dropped from %s: %s", namespace, ", ".join(schemas) or "nothing")
    return dg.Output(
        None,
        metadata={
            "namespace": dg.MetadataValue.text(namespace),
            "dropped": dg.MetadataValue.json(schemas),
        },
    )


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[drop_dbt_check]),
    description=(
        "Drop the scratch namespace a dbt_check of this name built in: every "
        "schema of <environment>_check_<name>, and nothing else. Refuses "
        "while a dbt_check of that name is queued or running. Run again, it "
        "finds nothing to drop and says so."
    ),
    executor_def=dg.in_process_executor,
    tags={**STARTABLE, **CHECK_LANE, "dagster/max_retries": "0"},
)

defs = dg.Definitions(jobs=[job])
