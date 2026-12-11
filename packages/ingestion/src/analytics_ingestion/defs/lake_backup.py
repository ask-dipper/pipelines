"""Opt-in DuckLake backups and independent checks of the recovery point."""

import os
from collections.abc import Mapping
from uuid import UUID

import dagster as dg
from analytics_client_config import ClientConfig
from analytics_client_config.run_tags import DBT_PROJECT, WORK_LANE

from analytics_ingestion.backup.__main__ import check
from analytics_ingestion.backup.operations import backup, days
from analytics_ingestion.backup.store import (
    ARCHIVE_URI,
    MAX_AGE_HOURS,
    RETENTION_DAYS,
    SCHEDULE,
)
from analytics_ingestion.client import client_config
from analytics_ingestion.defs.lake_maintenance import LAKE_ENVIRONMENTS


@dg.op
def capture_catalog_and_files(context: dg.OpExecutionContext) -> None:
    completed = backup(os.environ, UUID(context.run_id))
    context.log.info(
        "Completed lake backup %s at snapshot %d",
        completed.generation,
        completed.snapshot,
    )


lake_backup = dg.JobDefinition(
    graph_def=dg.GraphDefinition(
        name="lake_backup", node_defs=[capture_catalog_and_files]
    ),
    tags={**WORK_LANE, **DBT_PROJECT},
    executor_def=dg.in_process_executor,
)


@dg.op
def check_backup_age(context: dg.OpExecutionContext) -> None:
    context.log.info("Latest completed lake backup %s", check())


lake_backup_freshness = dg.JobDefinition(
    graph_def=dg.GraphDefinition(
        name="lake_backup_freshness", node_defs=[check_backup_age]
    ),
    executor_def=dg.in_process_executor,
)


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    if (
        config.ducklake is None
        or env.get("ANALYTICS_ENVIRONMENT") not in LAKE_ENVIRONMENTS
        or not env.get(ARCHIVE_URI)
    ):
        return dg.Definitions()
    days(env, RETENTION_DAYS)
    days(env, MAX_AGE_HOURS)
    schedules = [
        dg.ScheduleDefinition(
            job=job,
            cron_schedule=cron,
            execution_timezone="UTC",
            default_status=dg.DefaultScheduleStatus.RUNNING,
        )
        for job, cron in (
            (lake_backup, env[SCHEDULE]),
            (lake_backup_freshness, "15 * * * *"),
        )
    ]
    return dg.Definitions(
        jobs=[lake_backup, lake_backup_freshness], schedules=schedules
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
