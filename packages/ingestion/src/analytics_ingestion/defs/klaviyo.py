"""Klaviyo asset, job and sweep schedule (ADR 0024).

Every run sweeps the Klaviyo entities into ``raw_klaviyo``. Nothing registers
unless client.yaml lists ``klaviyo`` and its settings file is readable; its
``schedule`` block adds the daily sweep schedule, stopped at first, whose cron
``schedule.refresh`` overrides.
"""

import os
from collections.abc import Mapping
from datetime import UTC, datetime

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import ScheduleSpec, require_files
from analytics_ingestion.kit.dagster import build_schedules as source_schedules
from analytics_ingestion.klaviyo.source import (
    DATASET_DESCRIPTION,
    SOURCE,
    KlaviyoRun,
    load,
)

JOB_NAME = "klaviyo_load"
OP_NAME = "raw__klaviyo__klaviyo_raw"
SCHEDULES = ScheduleSpec(
    source=SOURCE,
    job=JOB_NAME,
    op=OP_NAME,
    reconcile_job=None,
    # Daily, before the reporting day starts.
    refresh_cron="0 3 * * *",
    refresh_kind="sweep",
    nightly_kind="sweep",
    nightly_cron=None,
    nightly_window=None,
    reconcile_cron=None,
)


class KlaviyoConfig(dg.Config):
    """The schedule sends a window; a sweep reads everything and ignores it.

    Rows are stamped with the run's start, not ``end``, so a manual run with an
    old ``end`` cannot make current rows look deleted."""

    kind: str = "sweep"
    start: str | None = None
    end: str | None = None


@dg.asset(
    name="klaviyo_raw",
    key_prefix=["raw", SOURCE],
    group_name=SOURCE,
    kinds={"dlt", "klaviyo"},
    description=DATASET_DESCRIPTION,
)
# MaterializeResult's value type parameter is unknown when no value is returned.
def klaviyo_raw(  # pyright: ignore[reportUnknownParameterType]
    context: dg.AssetExecutionContext, config: KlaviyoConfig
) -> dg.MaterializeResult:  # pyright: ignore[reportMissingTypeArgument]
    if config.kind != "sweep":
        raise dg.Failure("kind must be sweep", allow_retries=False)
    run = KlaviyoRun(
        context.run.run_id, "sweep", datetime.now(UTC).replace(microsecond=0)
    )
    try:
        metadata = load(os.environ, run)
    except ValueError as error:
        raise dg.Failure(str(error), allow_retries=False) from None
    return dg.MaterializeResult(metadata=metadata)


# define_asset_job exposes an untyped third-party return type.
JOB = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType, reportAny]
    name=JOB_NAME,
    selection=[klaviyo_raw],
    tags={
        "analytics/exclusive-resource": SOURCE,
        "dagster/retry_on_asset_or_op_failure": "false",
        "dagster/max_runtime": "3600",
    },
    executor_def=dg.in_process_executor,
    description="Sweep every Klaviyo entity into raw_klaviyo.",
)


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    klaviyo = config.sources.klaviyo
    if klaviyo is None:
        return dg.Definitions()
    require_files(env, SOURCE)
    return dg.Definitions(
        assets=[klaviyo_raw],
        jobs=[JOB],
        schedules=source_schedules(
            SCHEDULES, klaviyo.schedule, config.reporting_time_zone
        ),
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
