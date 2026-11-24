"""Roster load and reread, enabled by listing ``roster`` in client.yaml.

``roster_load`` is the routine run; with a ``start`` it reads the days asked
for instead, in pieces of at most ``WINDOW_DAYS``. ``roster_reread`` reads
recent attributions and rewards again and records what Roster deleted. Both
write one dataset and one cursor, so they share an exclusive resource and
never run at once.

A ``schedule`` block adds two schedules, stopped at first: the load at its
``refresh`` cadence and the reread every week. Without one, both jobs run
only by hand.
"""

import os
from collections.abc import Mapping
from datetime import timedelta

import dagster as dg
from pydantic import Field

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import (
    BACKGROUND_PRIORITY,
    RECONCILE_HOUR,
    Load,
    Windowed,
    cron,
    job_tags,
    manual_capture,
)
from analytics_ingestion.roster.reread import DEFAULT_DAYS, reread
from analytics_ingestion.roster.source import (
    DATASET,
    DATASET_DESCRIPTION,
    SOURCE,
    WINDOW_DAYS,
    load,
)

JOB_NAME = "roster_load"
REREAD_JOB_NAME = "roster_reread"
# Dagster wants op and graph names unique, so the op differs from its job.
REREAD_OP_NAME = f"{REREAD_JOB_NAME}_op"
# On 2026-11-17 a routine run took 15 to 30 minutes, most of it rewards
# updated in the last hours, and 30 days of history about 50 minutes.
MAX_RUNTIME = timedelta(hours=2)
# 120 days was estimated at 1 to 1.5 hours; slow windows add to that.
REREAD_MAX_RUNTIME = timedelta(hours=8)


class RosterRereadConfig(dg.Config):
    """One reread of recent attributions and rewards."""

    days: int = Field(
        default=DEFAULT_DAYS,
        description="How many days back to read again, counted from when the "
        "run starts. A row updated in those days that Roster no longer has "
        "is recorded as deleted.",
    )


@dg.op(
    name=REREAD_OP_NAME,
    description="Read recent Roster attributions and rewards again and "
    "record the rows Roster confirms it deleted.",
)
def roster_reread_op(
    context: dg.OpExecutionContext, config: RosterRereadConfig
) -> None:
    try:
        report = reread(os.environ, config.days)
    except ValueError as error:
        raise dg.Failure(str(error), allow_retries=False) from None
    context.add_output_metadata(report)


roster_reread_job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=REREAD_JOB_NAME, node_defs=[roster_reread_op]),
    tags=job_tags(SOURCE, REREAD_MAX_RUNTIME),
    description="Read the last days of Roster attributions and rewards again, "
    "to pick up what Roster changed without a new update time and to record "
    "deletions.",
)


def _reread_schedule(time_zone: str) -> dg.ScheduleDefinition:
    """Weekly, stopped at first. A tick queues behind a running load."""
    name = f"{REREAD_JOB_NAME}_schedule"

    def evaluate(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
        tick = context.scheduled_execution_time.isoformat()
        return dg.RunRequest(
            run_key=f"{REREAD_JOB_NAME}:{tick}", tags=BACKGROUND_PRIORITY
        )

    return dg.ScheduleDefinition(
        name=name,
        job_name=REREAD_JOB_NAME,
        cron_schedule=cron("weekly", name, RECONCILE_HOUR),
        execution_timezone=time_zone,
        execution_fn=evaluate,
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.roster
    if options is None:
        return dg.Definitions()
    loads = manual_capture(
        config,
        env,
        source=SOURCE,
        asset="roster_raw",
        job=Load(JOB_NAME, DATASET),
        kinds={"dlt"},
        description=DATASET_DESCRIPTION,
        run=Windowed(load, largest=WINDOW_DAYS),
        max_runtime=MAX_RUNTIME,
        schedule=options.schedule,
    )
    schedules = (
        []
        if options.schedule is None
        else [_reread_schedule(config.reporting_time_zone)]
    )
    rereads = dg.Definitions(jobs=[roster_reread_job], schedules=schedules)
    return dg.Definitions.merge(loads, rereads)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
