"""Check a draft of the client's dbt project in a scratch namespace.

A tool that writes the client's models for a person, such as Dipper, commits
the draft to a branch of the client repository and starts ``dbt_check`` with
that ``ref`` and a ``name``. The run reads the project from that commit
(``client_project``), parses it and runs the toolkit's manifest checks, then
builds it, tests included, into ``<environment>_check_<name>``, the name's
runs of underscores each brought to one: schemas such as
``development_check_orders_staging`` and ``development_check_orders_marts``,
apart from the ones people read. It reports each model's and test's outcome
as run metadata, which Dagster's API returns, and never any row: a status, the
rows the warehouse says a statement wrote where it says, and how many rows
broke each failed test. The run fails when a check or the build does.

Running again with the same name replaces that scratch build. Nothing removes
a scratch namespace; it holds a copy of the client's models, so its schemas
need the same care as the real ones.
"""

import os
import re
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path

import dagster as dg
from pydantic import Field

from analytics_transformations.client_project import client_project
from analytics_transformations.dbt_runs import NodeResult, Where, results, run_dbt
from analytics_transformations.defs.dbt_build import STARTABLE
from analytics_transformations.defs.dbt_docs import docs_namespace
from analytics_transformations.manifest_checks import check_manifest
from analytics_transformations.manifest_values import read_json
from analytics_transformations.run_lanes import CHECK_LANE

JOB_NAME = "dbt_check"
NAME = re.compile(r"[a-z][a-z0-9_]{0,39}")


class CheckConfig(dg.Config):
    """Which draft to check, and where its scratch build goes."""

    ref: str = Field(
        description=(
            "The branch, tag or commit ID in the client repository that holds "
            "the draft."
        )
    )
    name: str = Field(
        description=(
            "Lowercase letters, digits and underscores naming the scratch "
            "build, such as orders_draft. A later check with the same name "
            "replaces it."
        )
    )


@dataclass(frozen=True)
class Report:
    """What a check found: the commit, the namespace, and each node's outcome."""

    commit: str | None
    namespace: str
    nodes: Sequence[NodeResult]

    def metadata(
        self,
    ) -> dict[str, dg.TextMetadataValue | dg.IntMetadataValue | dg.JsonMetadataValue]:
        failed = [node for node in self.nodes if node.status in ("error", "fail")]
        return {
            "commit": dg.MetadataValue.text(self.commit or ""),
            "namespace": dg.MetadataValue.text(self.namespace),
            "failed": dg.MetadataValue.int(len(failed)),
            "nodes": dg.MetadataValue.json([asdict(node) for node in self.nodes]),
        }


def scratch_namespace(env: Mapping[str, str], name: str) -> str:
    if not NAME.fullmatch(name):
        raise ValueError(
            f"{name!r} must be lowercase letters, digits and underscores, "
            "starting with a letter, at most 40 characters"
        )
    # A staging model's name, stg_<source>__<entity>, has two underscores in a
    # row, which generate_schema_name refuses in a namespace.
    return f"{docs_namespace(env)}_check_{re.sub('_+', '_', name).rstrip('_')}"


def check(env: Mapping[str, str], ref: str, name: str) -> Report:
    """Parse, check and build the draft at ``ref``; raise ``dg.Failure`` with
    the report when any step fails."""
    namespace = scratch_namespace(env, name)
    with (
        client_project(env, ref) as project,
        tempfile.TemporaryDirectory(prefix="dbt-check-") as folder,
    ):
        where = Where(project.path, namespace, Path(folder))
        try:
            run_dbt(env, "parse", where)
            check_manifest(
                read_json(where.target / "manifest.json"), namespace=namespace
            )
            run_dbt(env, "build", where)
        except (RuntimeError, ValueError) as error:
            report = Report(project.commit, namespace, results(where.target))
            raise dg.Failure(str(error), metadata=report.metadata()) from None
        return Report(project.commit, namespace, results(where.target))


@dg.op(
    description="Check and build the draft into its scratch namespace.",
    out=dg.Out(dg.Nothing),
)
def check_dbt_draft(
    context: dg.OpExecutionContext, config: CheckConfig
) -> dg.Output[None]:
    report = check(os.environ, config.ref, config.name)
    context.log.info("dbt check passed in %s", report.namespace)
    return dg.Output(None, metadata=report.metadata())


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[check_dbt_draft]),
    description=(
        "Check a draft of the client's dbt project from a branch or commit of "
        "its repository: parse it, run the toolkit's model checks, and build "
        "it with every test into a scratch namespace named for the draft. "
        "Reports each model's and test's outcome, never a row. Needs the "
        "client repository mounted."
    ),
    executor_def=dg.in_process_executor,
    tags={**STARTABLE, **CHECK_LANE, "dagster/max_retries": "0"},
)

defs = dg.Definitions(jobs=[job])
