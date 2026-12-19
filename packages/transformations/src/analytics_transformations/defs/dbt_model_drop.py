"""Drop the relation a model, seed, or snapshot the client removed left
behind (ADR 0061, ADR 0062).

dbt never drops a relation whose node is gone: deleting a model's, seed's, or
snapshot's file leaves its table or view in the warehouse. A person, or a tool
that edits the client's models for one, starts ``dbt_model_drop`` with the
``model``'s name once the client repository's latest commit no longer has it.
The run parses the client's project at that commit (``client_project``) and
refuses while any node of it, enabled or not, is called or aliased ``model``,
so it never drops a node of the toolkit's dbt package or a live one. Then it
drops the relation of that name in each model, seed, and snapshot schema of
the environment's namespace (``<environment>_staging``, ``_intermediate``,
``_marts``, ``_seeds`` and ``_snapshots``) through the macro in
``dbt/macros/drops.sql``. It holds the ``dbt_project`` exclusive
resource, as ``dbt_build`` does, so it never runs during a build. Run again,
it finds nothing and says so.
"""

import os
import re
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import dagster as dg
from analytics_client_config.run_tags import DBT_PROJECT, WORK_LANE, startable_tags
from pydantic import Field

from analytics_transformations.client_project import ProjectError, client_project
from analytics_transformations.dbt_runs import Where, parse_build, run_operation
from analytics_transformations.defs.dbt_docs import docs_namespace
from analytics_transformations.drops import dropped
from analytics_transformations.manifest_values import mapping, read_json, sequence

JOB_NAME = "dbt_model_drop"
MACRO = "analytics_drop_model"
NAME = re.compile(r"[a-z][a-z0-9_]{0,254}")
TOOLKIT = "analytics_toolkit"
# What a run reports: the model, each relation dropped, and the commit checked
# when the client repository is mounted.
METADATA = ("commit", "model", "dropped")


class ModelDropConfig(dg.Config):
    """Which removed model's relation to drop."""

    model: str = Field(
        description=(
            "The removed model's, seed's, or snapshot's name, such as "
            "fct_old_orders: its relation is dropped from the environment's "
            "staging, intermediate, marts, seeds and snapshots schemas. Refused "
            "while the client project's latest commit has a node of that name, "
            "or the toolkit does."
        )
    )


class Refused(Exception):
    """The model may not be dropped; the message says why."""


@dataclass(frozen=True)
class Dropped:
    commit: str | None
    relations: list[str]


def owner(manifest: object, model: str) -> str | None:
    """The package of a node called or aliased ``model``, enabled or not."""
    found = mapping(manifest)
    nodes = list(mapping(found.get("nodes")).values())
    for versions in mapping(found.get("disabled") or {}).values():
        nodes.extend(sequence(versions))
    for node in map(mapping, nodes):
        names = {node.get("name"), node.get("alias")}
        if model in {str(name).lower() for name in names if name}:
            return str(node.get("package_name"))
    return None


def refusal(model: str, package: str | None) -> str | None:
    if package == TOOLKIT:
        return f"{model} is a model of the toolkit's dbt package; it stays."
    if package is not None:
        return (
            f"The client project's latest commit still has {model}; remove it "
            "there, then drop it."
        )
    return None


def drop_model(env: Mapping[str, str], model: str) -> Dropped:
    """Drop ``model``'s relations once the client's project no longer has
    it; raise ``Refused`` while it does."""
    if not NAME.fullmatch(model):
        raise Refused(f"{model!r} is not a model name: a lowercase identifier.")
    with (
        client_project(env) as project,
        tempfile.TemporaryDirectory(prefix="dbt-model-drop-") as folder,
    ):
        where = Where(project.path, docs_namespace(env), Path(folder))
        dbt_env = project.environment(env)
        parse_build(dbt_env, where)
        package = owner(read_json(where.target / "manifest.json"), model)
        refused = refusal(model, package)
        if refused is not None:
            raise Refused(refused)
        output = run_operation(dbt_env, MACRO, {"model": model}, where)
        return Dropped(project.commit, dropped(output))


@dg.op(
    description=(
        "Drop the relation of a model, seed, or snapshot the client project removed."
    ),
    out=dg.Out(dg.Nothing),
)
def drop_dbt_model(
    context: dg.OpExecutionContext, config: ModelDropConfig
) -> dg.Output[None]:
    try:
        result = drop_model(os.environ, config.model)
    except (Refused, ProjectError, RuntimeError, ValueError) as error:
        raise dg.Failure(str(error)) from None
    said = ", ".join(result.relations) or "nothing"
    context.log.info("Dropped for %s: %s", config.model, said)
    metadata = {
        "model": dg.MetadataValue.text(config.model),
        "dropped": dg.MetadataValue.json(result.relations),
    }
    if result.commit is not None:
        metadata["commit"] = dg.MetadataValue.text(result.commit)
    return dg.Output(None, metadata=metadata)


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[drop_dbt_model]),
    description=(
        "Drop the table or view a model, seed, or snapshot left behind once "
        "the client removed it: the relation of that name in the environment's "
        "staging, intermediate, marts, seeds and snapshots schemas. Refuses "
        "while the client project's latest commit has a node of that name, or "
        "the toolkit does. Never "
        "runs during a build. Run again, it finds nothing to drop and says so."
    ),
    executor_def=dg.in_process_executor,
    tags={
        **startable_tags("maintenance"),
        **WORK_LANE,
        **DBT_PROJECT,
        "dagster/max_retries": "0",
    },
)

defs = dg.Definitions(jobs=[job])
