"""The schedules of the reference Dagster consumer (``kit.partitioned``):
a source's refresh, and its weekly run of the tables too slow to read every
day or whose late data outlasts the refresh's rereads."""

from collections.abc import Iterator
from datetime import UTC, timedelta

import dagster as dg
from analytics_client_config import Refresh
from analytics_client_config.lanes import allowed
from dagster._core.definitions.unresolved_asset_job_definition import (
    UnresolvedAssetJobDefinition,
)

from analytics_ingestion.kit.dagster import (
    ACTIVE,
    BACKGROUND_PRIORITY,
    NIGHTLY_HOUR,
    REFRESH_PRIORITY,
    cadence_tags,
    cron,
    load_job,
    refresh_cron,
    schedule_tags,
    tick,
)
from analytics_ingestion.kit.incremental import READ_FROM, read_on_from
from analytics_ingestion.kit.plan import Plan, snapshot_keys, table_keys, windowed_keys
from analytics_ingestion.kit.windowed import WindowedSource

RANGE_START = "dagster/asset_partition_range_start"
RANGE_END = "dagster/asset_partition_range_end"
# Run monitoring stops a weekly run after a day.
WEEKLY_MAX_RUNTIME = timedelta(days=1)


def refresh_schedule(
    source: WindowedSource,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition | None,
    time_zone: str,
) -> dg.ScheduleDefinition:
    """``<job without _load>_refresh_schedule``: one run of every table but
    the weekly ones, for the current partition and the ``rerun_days`` before
    it when the source has windowed tables, stopped at first."""
    job = plan.job.name
    cadence = plan.schedule or Refresh("daily")
    weekly = table_keys(source, (t for t in source.tables if t.name in plan.weekly))
    chosen = None
    if weekly:
        chosen = [k for k in table_keys(source).values() if k not in weekly.values()]

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> Iterator[dg.RunRequest | dg.SkipReason]:
        now = tick(context)
        if context.instance.get_run_records(
            filters=dg.RunsFilter(job_name=job, statuses=ACTIVE), limit=1
        ):
            yield dg.SkipReason(f"A {job} run is queued, running or canceling")
            return
        run_key = f"{job}:{now.isoformat()}"
        if daily is None:
            yield dg.RunRequest(
                run_key=run_key, asset_selection=chosen, tags=REFRESH_PRIORITY
            )
            return
        keys = daily.get_partition_keys(current_time=now)
        if not keys:
            yield dg.SkipReason("Before the source's first day")
            return
        today = keys[-1]
        since = None
        if plan.incremental:
            began = daily.time_window_for_partition_key(today).start
            since = read_on_from(
                context.instance,
                snapshot_keys(source, plan.weekly).values(),
                windowed_keys(source).values(),
                (today, began.astimezone(UTC)),
            )
        if since is not None:
            yield dg.RunRequest(
                run_key=run_key,
                asset_selection=list(windowed_keys(source).values()),
                tags={
                    RANGE_START: today,
                    RANGE_END: today,
                    READ_FROM: since.isoformat(),
                    **REFRESH_PRIORITY,
                },
            )
            return
        first = keys[max(0, len(keys) - 1 - plan.rerun_days)]
        yield dg.RunRequest(
            run_key=run_key,
            asset_selection=chosen,
            tags={RANGE_START: first, RANGE_END: keys[-1], **REFRESH_PRIORITY},
        )

    name = f"{job.removesuffix('_load')}_refresh_schedule"
    return dg.ScheduleDefinition(
        name=name,
        job_name=job,
        cron_schedule=refresh_cron(cadence, name),
        execution_timezone=time_zone,
        execution_fn=evaluate,
        tags=cadence_tags(source.name),
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )


def weekly_schedule(
    source: WindowedSource,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition | None,
    time_zone: str,
) -> dg.ScheduleDefinition:
    """``<job without _load>_weekly_schedule``: one run early each Sunday of
    the weekly tables and the windowed tables reread weekly, over the current
    partition and the most days a reread names before it, stopped at first.
    It queues behind a running load."""
    job = plan.job.name
    chosen = plan.weekly | plan.weekly_rereads.keys()
    weekly = table_keys(source, (t for t in source.tables if t.name in chosen))
    days = max(plan.weekly_rereads.values(), default=0)
    tags = {
        "dagster/max_runtime": str(int(WEEKLY_MAX_RUNTIME.total_seconds())),
        **BACKGROUND_PRIORITY,
    }

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> dg.RunRequest | dg.SkipReason:
        now = tick(context)
        run_key = f"{job}:weekly:{now.isoformat()}"
        span: dict[str, str] = {}
        if daily is not None and plan.weekly_rereads:
            keys = daily.get_partition_keys(current_time=now)
            if not keys:
                return dg.SkipReason("Before the source's first day")
            span = {RANGE_START: keys[max(0, len(keys) - 1 - days)]}
            span[RANGE_END] = keys[-1]
        return dg.RunRequest(
            run_key=run_key,
            asset_selection=list(weekly.values()),
            tags={**span, **tags},
        )

    name = f"{job.removesuffix('_load')}_weekly_schedule"
    return dg.ScheduleDefinition(
        name=name,
        job_name=job,
        cron_schedule=cron("weekly", name, NIGHTLY_HOUR),
        execution_timezone=time_zone,
        execution_fn=evaluate,
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )


def plan_schedules(
    source: WindowedSource,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition | None,
    time_zone: str,
) -> list[dg.ScheduleDefinition]:
    """The refresh and optional weekly schedules for a single-job ``plan``."""
    if plan.schedule is None:
        return []
    timers = [refresh_schedule(source, plan, daily, time_zone)]
    if plan.weekly or plan.weekly_rereads:
        timers.append(weekly_schedule(source, plan, daily, time_zone))
    return timers


def table_refresh_schedule(
    source: WindowedSource,
    plan: Plan,
    table: str,
    time_zone: str,
) -> dg.ScheduleDefinition | None:
    """``<job without _load>_refresh_schedule`` for a single table's job,
    stopped at first, tagged with ``sources.<source>.tables.<table>.schedule``."""
    if (
        plan.table_schedules is None
        or (cadence := plan.table_schedules.get(table)) is None
    ):
        return None
    job = f"{plan.job.name.removesuffix('_load')}_{table}_load"

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> Iterator[dg.RunRequest | dg.SkipReason]:
        now = tick(context)
        if context.instance.get_run_records(
            filters=dg.RunsFilter(job_name=job, statuses=ACTIVE), limit=1
        ):
            yield dg.SkipReason(f"A {job} run is queued, running or canceling")
            return
        yield dg.RunRequest(run_key=f"{job}:{now.isoformat()}", tags=REFRESH_PRIORITY)

    name = f"{job.removesuffix('_load')}_refresh_schedule"
    block = f"sources.{source.name}.tables.{table}"
    return dg.ScheduleDefinition(
        name=name,
        job_name=job,
        cron_schedule=refresh_cron(cadence, name),
        execution_timezone=time_zone,
        execution_fn=evaluate,
        tags=schedule_tags(block, allowed(source.name.split(".")[0])),
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )


def table_definitions(
    source: WindowedSource,
    plan: Plan,
    tags: dict[str, str],
    time_zone: str,
) -> tuple[list[UnresolvedAssetJobDefinition], list[dg.ScheduleDefinition]]:
    """One startable job and optional refresh schedule per table of ``source``."""
    keys = table_keys(source)
    prefix = plan.job.name.removesuffix("_load")
    jobs: list[UnresolvedAssetJobDefinition] = []
    timers: list[dg.ScheduleDefinition] = []
    for table in source.tables:
        job_name = f"{prefix}_{table.name}_load"
        about = f"Load {source.name}.{table.name}."
        jobs.append(
            load_job(job_name, dg.AssetSelection.assets(keys[table.name]), tags, about)
        )
        if (
            timer := table_refresh_schedule(source, plan, table.name, time_zone)
        ) is not None:
            timers.append(timer)
    return jobs, timers
