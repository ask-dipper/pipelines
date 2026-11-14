"""One serialized Dagster job per kit source, with an optional schedule.

The job exists only when client.yaml lists the source and its settings file
(and, remotely, the warehouse credential file) is readable. A source that
passes a ``schedule`` from client.yaml also gets one schedule for the job,
named like Shopify's ``<job without _load>_refresh_schedule``, on
``schedule.refresh`` or the source's default cron, in the client's reporting
time zone and stopped at first. Without one, the job runs only by hand.
"""

import os
from collections.abc import Callable, Mapping

import dagster as dg

from analytics_ingestion.client import ClientConfig, Schedule
from analytics_ingestion.kit.runtime import readable, settings_path, target

Metadata = dict[str, str | int | list[str]]
Run = Callable[[Mapping[str, str]], Metadata]


def manual_capture(
    config: ClientConfig,
    env: Mapping[str, str],
    *,
    source: str,
    asset: str,
    job: str,
    kinds: set[str],
    description: str,
    run: Run,
    local_only: bool = False,
    max_runtime_seconds: int = 3600,
    tags: Mapping[str, str] | None = None,
    schedule: Schedule | None = None,
    default_cron: str | None = None,
) -> dg.Definitions:
    """``run`` receives the process environment and returns run metadata.
    A ``schedule`` needs the source's ``default_cron``."""
    if not config.enabled(source):
        return dg.Definitions()
    files = [
        ("ANALYTICS_SOURCE_SECRETS_ROOT", settings_path(env, source)),
        *target(env, source, local_only=local_only).credential_files(),
    ]
    for name, path in files:
        if not readable(path):
            raise ValueError(f"{name}: {path} must be readable before activation")

    @dg.asset(
        name=asset,
        key_prefix=["raw", source],
        group_name=source,
        kinds=kinds,
        description=description,
    )
    def materialize() -> dg.MaterializeResult[None]:
        return dg.MaterializeResult(value=None, metadata=run(os.environ))

    # The pinned Dagster factory's return type is partially untyped.
    capture = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType, reportAny]
        name=job,
        selection=[materialize],
        tags={
            "analytics/exclusive-resource": source.replace("_", "-"),
            "dagster/retry_on_asset_or_op_failure": "false",
            # Run monitoring stops a run that outlives its bounded reads and load.
            "dagster/max_runtime": str(max_runtime_seconds),
            **(tags or {}),
        },
    )
    if schedule is None:
        return dg.Definitions(assets=[materialize], jobs=[capture])
    if default_cron is None:
        raise ValueError(f"{source} needs a default cron to be scheduled")
    try:
        timer = dg.ScheduleDefinition(
            name=f"{job.removesuffix('_load')}_refresh_schedule",
            job=capture,
            cron_schedule=schedule.refresh or default_cron,
            execution_timezone=config.reporting_time_zone,
            default_status=dg.DefaultScheduleStatus.STOPPED,
        )
    except dg.DagsterInvalidDefinitionError as error:
        raise ValueError(
            f"Invalid schedule in client.yaml sources.{source}.schedule.refresh: "
            f"{error}"
        ) from None
    return dg.Definitions(assets=[materialize], jobs=[capture], schedules=[timer])
