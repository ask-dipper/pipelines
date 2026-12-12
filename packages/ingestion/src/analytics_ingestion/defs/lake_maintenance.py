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
from datetime import UTC, datetime, timedelta

import dagster as dg
from analytics_client_config import ClientConfig, load
from analytics_client_config.run_tags import DBT_PROJECT, WORK_LANE

from analytics_ingestion.client import client_config
from analytics_ingestion.kit.dagster import (
    BACKGROUND_PRIORITY,
    NIGHTLY_HOUR,
    busy,
    cron,
    tick,
)
from analytics_ingestion.kit.lake_maintenance import (
    VACUUM_FULL_MIN_SNAPSHOTS,
    Vacuumed,
    maintain,
    settle_period,
    vacuum_ducklake,
)
from analytics_ingestion.kit.partitioned_schedules import WEEKLY_MAX_RUNTIME
from analytics_ingestion.kit.runtime import DuckLake, target

JOB_NAME = "lake_maintenance"
SCHEDULE_NAME = f"{JOB_NAME}_schedule"
# The environments whose loads write the lake.
LAKE_ENVIRONMENTS = ("development", "production")
# The first run on a lake that has never been maintained expires every
# snapshot it made, which takes longest.
MAX_SECONDS = 4 * 60 * 60
MAX_RUNTIME = "dagster/max_runtime"


def run_limits(
    repository: dg.RepositoryDefinition, instance: dg.DagsterInstance
) -> list[timedelta]:
    """Every limit a run may run under: each job's here, a weekly audit's,
    and the instance's for a run with none, which jobs elsewhere, such as
    ``dbt_build``, stay within. Raises ``dg.Failure`` when run monitoring is
    off or sets no default, since then a run may outlast any settle period."""
    default = instance.run_monitoring_max_runtime_seconds
    if not instance.run_monitoring_enabled or not default:
        raise dg.Failure(
            "Run monitoring is off or sets no max_runtime_seconds, so a run "
            "may outlast any settle period and lose a file it reads or writes."
        )
    declared = (job.tags.get(MAX_RUNTIME) for job in repository.get_all_jobs())
    return [
        timedelta(seconds=default),
        WEEKLY_MAX_RUNTIME,
        *(timedelta(seconds=int(tag)) for tag in declared if tag),
    ]


def settle_for(context: dg.OpExecutionContext) -> timedelta:
    """The settle period of this run's code location and instance."""
    return settle_period(run_limits(context.repository_def, context.instance))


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
    settle = settle_for(context)
    lake = target(os.environ, JOB_NAME)
    done = maintain(lake.destination(), days, datetime.now(UTC), settle)
    vacuumed = (
        vacuum_ducklake(
            lake.warehouse, full=done.snapshots >= VACUUM_FULL_MIN_SNAPSHOTS
        )
        if done.snapshots > 0 and isinstance(lake.warehouse, DuckLake)
        else Vacuumed(0, 0)
    )
    context.log.info(
        "Kept %d days of snapshots: expired %d, deleted %d old and %d orphaned "
        "files older than %s; vacuumed %d catalog tables full and %d analyzed",
        days,
        done.snapshots,
        done.files,
        done.orphans,
        settle,
        vacuumed.full,
        vacuumed.analyzed,
    )
    return dg.Output(
        None,
        metadata={
            "time_travel_days": dg.MetadataValue.int(days),
            "settle_hours": dg.MetadataValue.float(settle / timedelta(hours=1)),
            "snapshots_expired": dg.MetadataValue.int(done.snapshots),
            "files_deleted": dg.MetadataValue.int(done.files),
            "orphaned_files_deleted": dg.MetadataValue.int(done.orphans),
            "catalog_tables_vacuumed_full": dg.MetadataValue.int(vacuumed.full),
            "catalog_tables_analyzed": dg.MetadataValue.int(vacuumed.analyzed),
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
    if (skip := busy(context, JOB_NAME)) is not None:
        yield skip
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
