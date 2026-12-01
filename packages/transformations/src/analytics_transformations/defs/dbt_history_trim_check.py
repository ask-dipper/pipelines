"""Check whether rebuilding the reviewed dbt project will remove trimmed rows."""

import os
import re
import tempfile
from pathlib import Path

import dagster as dg
from analytics_client_config import HISTORY_TRIM_SOURCES
from analytics_client_config.run_tags import RULES_LANE, STARTABLE

from analytics_transformations.client_project import ProjectError, client_project
from analytics_transformations.dbt_runs import Where, run_dbt
from analytics_transformations.defs.dbt_docs import docs_namespace
from analytics_transformations.manifest_values import mapping, read_json, sequence, text

JOB_NAME = "dbt_history_trim_check"
OP_NAME = "check_history_trim_project"
COMMIT = re.compile(r"[0-9a-f]{40}")


def check_manifest(raw: object, source: str, dataset: str) -> None:
    """Refuse downstream relations that can keep rows after an ordinary build."""
    manifest = mapping(raw)
    nodes = mapping(manifest["nodes"])
    children = mapping(manifest["child_map"])
    roots = mapping(manifest["sources"])
    pending = [
        key
        for key, value in roots.items()
        if (node := mapping(value)).get("source_name") == source
        or str(node.get("schema")).lower() == dataset.lower()
    ]
    if not pending:
        raise ValueError(
            f"The project does not declare a dbt source for {source} ({dataset})"
        )
    visited: set[str] = set()
    while pending:
        name = pending.pop()
        if name in visited:
            continue
        visited.add(name)
        if name in nodes:
            _check_node(name, mapping(nodes[name]))
        pending.extend(text(child) for child in sequence(children.get(name, [])))


def _check_node(name: str, node: dict[str, object]) -> None:
    kind = node.get("resource_type")
    if kind == "snapshot" or (
        kind == "model"
        and mapping(node["config"]).get("materialized")
        not in {"table", "view", "ephemeral"}
    ):
        raise ValueError(
            f"{name} can keep old rows after a rebuild; trim is not supported"
        )


class CheckConfig(dg.Config):
    source: str
    revision: str


@dg.op(name=OP_NAME, out=dg.Out(dg.Nothing))
def check_project(
    context: dg.OpExecutionContext, config: CheckConfig
) -> dg.Output[None]:
    if config.source not in HISTORY_TRIM_SOURCES or not COMMIT.fullmatch(
        config.revision
    ):
        raise dg.Failure("Provide a supported source and the reviewed client commit")
    env = os.environ
    dataset = env.get(
        f"{config.source.upper()}_DATASET", f"{config.source.upper()}_RAW"
    )
    try:
        with (
            client_project(env, config.revision, config_from_ref=True) as project,
            tempfile.TemporaryDirectory() as target,
        ):
            project_env = project.environment(env)
            where = Where(project.path, docs_namespace(project_env), Path(target))
            run_dbt(project_env, "parse", where)
            check_manifest(
                read_json(where.target / "manifest.json"), config.source, dataset
            )
    except (OSError, KeyError, ValueError, RuntimeError, ProjectError) as error:
        raise dg.Failure(
            f"Cannot verify the reporting models for this trim: {error}"
        ) from None
    context.log.info("Reporting models can rebuild after trimming %s", config.source)
    return dg.Output(
        None, metadata={"source": config.source, "revision": config.revision}
    )


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[check_project]),
    description=(
        "Check the dbt models that a history trim would affect without building them."
    ),
    executor_def=dg.in_process_executor,
    tags={**STARTABLE, **RULES_LANE, "dagster/max_runtime": "600"},
)


@dg.definitions
def defs() -> dg.Definitions:
    return dg.Definitions(jobs=[job])
