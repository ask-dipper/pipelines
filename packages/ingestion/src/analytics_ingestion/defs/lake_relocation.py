"""Developer-confirmed preparation jobs for an explicitly configured DuckLake client."""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config import ClientConfig
from analytics_client_config.run_tags import DBT_PROJECT, WORK_LANE, startable_tags
from pydantic import Field

from analytics_ingestion.client import client_config
from analytics_ingestion.defs.lake_maintenance import LAKE_ENVIRONMENTS
from analytics_ingestion.kit.lake_relocation.operations import prepare
from analytics_ingestion.kit.lake_relocation.state import MOVE_BUCKET


class Approval(dg.Config):
    """The developer's go-ahead for one storage operation."""

    confirm: bool = Field(
        description=(
            "Set true to confirm that this job should copy and verify the "
            "lake's files at the other storage location. It changes no "
            "catalog; the host's lake-cutover does that."
        )
    )


@dg.op(out=dg.Out(dg.Nothing))
def prepare_lake_files(
    context: dg.OpExecutionContext, config: Approval
) -> dg.Output[None]:
    if not config.confirm:
        raise dg.Failure("confirm the named storage operation before preparing files")
    side = "disk" if context.job_name == "lake_rollback" else "bucket"
    move = prepare(os.environ, side)
    context.log.info(
        "Operation %s stage %s, %d files and %d bytes verified",
        move.id,
        move.stage,
        move.files,
        move.bytes,
    )
    return dg.Output(
        None,
        metadata={
            "operation": str(move.id),
            "stage": move.stage,
            "files": move.files,
            "bytes": move.bytes,
        },
    )


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    if (
        config.ducklake is None
        or env.get("ANALYTICS_ENVIRONMENT") not in LAKE_ENVIRONMENTS
        or not env.get(MOVE_BUCKET)
    ):
        return dg.Definitions()
    jobs = [
        dg.JobDefinition(
            graph_def=dg.GraphDefinition(name=name, node_defs=[prepare_lake_files]),
            description=description,
            executor_def=dg.in_process_executor,
            tags={
                **WORK_LANE,
                **startable_tags("maintenance"),
                **DBT_PROJECT,
                "dagster/max_retries": "0",
            },
        )
        for name, description in (
            (
                "lake_move",
                "Prepare a verified bucket copy for host activation.",
            ),
            (
                "lake_rollback",
                "Prepare disk rollback including retained bucket writes.",
            ),
        )
    ]
    return dg.Definitions(jobs=jobs)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
