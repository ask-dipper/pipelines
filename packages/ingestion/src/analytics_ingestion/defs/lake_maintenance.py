"""Expire a DuckLake's old snapshots and delete the files nothing reads, nightly
(ADR 0078).

On a DuckLake client in development or production, the job
``lake_maintenance`` runs ``kit.lake_maintenance.maintain`` with the
``ducklake.time_travel_days`` client.yaml sets, and reports how many snapshots
expired and how many files it deleted. ``lake_maintenance_schedule`` starts it
every night in the client's reporting time zone, running from the start: a
lake that is never maintained keeps every snapshot it ever made, and every
dbt build makes thousands. The job holds the dbt project's exclusive tag, so
it never runs beside a build, the docs job or a dbt deletion. A Snowflake
client and the local target, whose loads write DuckDB files, have neither.
"""

import os
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime

import dagster as dg
from analytics_client_config import ClientConfig, load
from analytics_client_config.run_tags import DBT_PROJECT, WORK_LANE

from analytics_ingestion.client import client_config
from analytics_ingestion.kit.dagster import (
    ACTIVE,
    BACKGROUND_PRIORITY,
    NIGHTLY_HOUR,
    cron,
    tick,
)
from analytics_ingestion.kit.lake_maintenance import maintain
from analytics_ingestion.kit.runtime import target

JOB_NAME = "lake_maintenance"
SCHEDULE_NAME = f"{JOB_NAME}_schedule"
# The environments whose loads write the lake.
LAKE_ENVIRONMENTS = ("development", "production")
# The first run on a lake that has never been maintained expires every
# snapshot it made, which takes longest.
MAX_SECONDS = 4 * 60 * 60


def _days(env: Mapping[str, str]) -> int:
    settings = load(env).ducklake
    if settings is None:
        raise dg.Failure("client.yaml no longer names a DuckLake warehouse")
    return settings.time_travel_days


@dg.op(
    description="Expire old DuckLake snapshots and delete the files nothing reads.",
    out=dg.Out(dg.Nothing),
)
def maintain_lake(context: dg.OpExecutionContext) -> dg.Output[None]:
    days = _days(os.environ)
    lake = target(os.environ, JOB_NAME)
    done = maintain(lake.destination(), days, datetime.now(UTC))
    context.log.info(
        "Kept %d days of snapshots: expired %d, deleted %d old and %d orphaned files",
        days,
        done.snapshots,
        done.files,
        done.orphans,
    )
    return dg.Output(
        None,
        metadata={
            "time_travel_days": dg.MetadataValue.int(days),
            "snapshots_expired": dg.MetadataValue.int(done.snapshots),
            "files_deleted": dg.MetadataValue.int(done.files),
            "orphaned_files_deleted": dg.MetadataValue.int(done.orphans),
        },
    )


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[maintain_lake]),
    description=(
        "Expire the DuckLake's snapshots older than ducklake.time_travel_days, "
        "then delete the files only they read and files no snapshot lists. "
        "Never runs beside a dbt build."
    ),
    executor_def=dg.in_process_executor,
    tags={**WORK_LANE, **DBT_PROJECT, "dagster/max_runtime": str(MAX_SECONDS)},
)


def _evaluate(
    context: dg.ScheduleEvaluationContext,
) -> Iterator[dg.RunRequest | dg.SkipReason]:
    at = tick(context)
    if context.instance.get_run_records(
        filters=dg.RunsFilter(job_name=JOB_NAME, statuses=ACTIVE), limit=1
    ):
        yield dg.SkipReason(f"A {JOB_NAME} run is queued, running or canceling")
        return
    # Loads and builds waiting in the work lane go first.
    yield dg.RunRequest(
        run_key=f"{JOB_NAME}:{at.isoformat()}", tags=BACKGROUND_PRIORITY
    )


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    """The job and its nightly schedule, on a DuckLake client's lake only."""
    if config.ducklake is None or env.get("ANALYTICS_ENVIRONMENT") not in (
        LAKE_ENVIRONMENTS
    ):
        return dg.Definitions()
    schedule = dg.ScheduleDefinition(
        name=SCHEDULE_NAME,
        job=job,
        description=(
            "Nightly: expire DuckLake snapshots older than "
            "ducklake.time_travel_days and delete the files nothing reads."
        ),
        cron_schedule=cron("daily", SCHEDULE_NAME, NIGHTLY_HOUR),
        execution_timezone=config.reporting_time_zone,
        execution_fn=_evaluate,
        default_status=dg.DefaultScheduleStatus.RUNNING,
    )
    return dg.Definitions(jobs=[job], schedules=[schedule])


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
