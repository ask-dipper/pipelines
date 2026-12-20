"""Report the client project's staging relations to a source drop, without building."""

import hashlib
import os
import tempfile
from collections.abc import Mapping
from pathlib import Path

import dagster as dg
from analytics_client_config import config_path, load
from analytics_client_config.run_tags import RULES_LANE

from analytics_transformations.client_project import ProjectError, client_project
from analytics_transformations.dbt_runs import Where, parse_build
from analytics_transformations.defs.dbt_docs import docs_namespace
from analytics_transformations.layer_dependencies import TOOLKIT_PROJECT
from analytics_transformations.manifest_values import mapping, read_json, sequence, text

JOB_NAME = "dbt_staging_owners"


def claims(raw: object, schema: str) -> list[dict[str, str]]:
    """Physical names from dbt, not filenames or guesses about alias macros."""
    manifest = mapping(raw)
    nodes = list(mapping(manifest["nodes"]).values())
    for versions in mapping(manifest["disabled"]).values():
        nodes.extend(sequence(versions))
    found: list[dict[str, str]] = []
    for node in map(mapping, nodes):
        if node.get("resource_type") not in ("model", "seed", "snapshot"):
            continue
        if mapping(node["config"]).get("materialized") == "ephemeral":
            continue  # Inlined SQL has no warehouse relation.
        if text(node["package_name"]) == TOOLKIT_PROJECT:
            continue
        if text(node["schema"]).lower() == schema.lower():
            found.append({k: text(node[k]) for k in ("database", "alias", "unique_id")})
    return found


def _catalog(env: Mapping[str, str]) -> str:
    if docs_namespace(env) in {"local", "ci"}:
        return Path(
            env.get("DUCKDB_PATH", "/var/lib/analytics/working/warehouse.duckdb")
        ).stem
    match load(env).warehouse:
        case "ducklake":
            return "lake"
        case "motherduck":
            return env["MOTHERDUCK_DATABASE"]
        case "snowflake":
            return env["SNOWFLAKE_DATABASE"]


def inspect_project(env: Mapping[str, str]) -> dict[str, object]:
    config = config_path(env)
    digest = hashlib.sha256(config.read_bytes()).hexdigest()
    with client_project(env) as project, tempfile.TemporaryDirectory() as tmp:
        where = Where(project.path, docs_namespace(env), Path(tmp))
        parse_build(project.environment(env), where)
        schema = f"{where.namespace}_staging"
        models = claims(read_json(where.target / "manifest.json"), schema)
        if hashlib.sha256(config.read_bytes()).hexdigest() != digest:
            raise ValueError(
                "Client settings changed during the ownership check; retry."
            )
        return {
            "commit": project.commit,
            "settings": digest,
            "staging_schema": schema,
            "catalog": _catalog(env),
            "models": models,
        }


@dg.op(out=dg.Out(dg.Nothing))
def inspect_staging() -> dg.Output[None]:
    try:
        report = inspect_project(os.environ)
    except (ProjectError, OSError, RuntimeError, KeyError, ValueError) as error:
        raise dg.Failure(f"Cannot verify staging ownership: {error}") from None
    return dg.Output(None, metadata={"ownership": dg.MetadataValue.json(report)})


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[inspect_staging]),
    description="Identify the current dbt project's staging models and aliases.",
    executor_def=dg.in_process_executor,
    tags={**RULES_LANE, "dagster/max_retries": "0", "dagster/max_runtime": "600"},
)

defs = dg.Definitions(jobs=[job])
