"""The schedules of the reference Dagster consumer (``kit.partitioned``):
a source's refresh, and its weekly run of the tables too slow to read every
day or whose late data outlasts the refresh's rereads."""

from collections.abc import Iterable, Iterator, Sequence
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
from analytics_ingestion.kit.incremental import READ_FROM, complete_days, read_on_from
from analytics_ingestion.kit.plan import Plan, snapshot_keys, table_keys, windowed_keys
from analytics_ingestion.kit.windowed import WindowedSource

RANGE_START = "dagster/asset_partition_range_start"
RANGE_END = "dagster/asset_partition_range_end"
# Run monitoring stops a weekly run after a day.
WEEKLY_MAX_RUNTIME = timedelta(days=1)
# A weekly refresh runs every seven days, so it reads at least the last seven
# days before the current partition to overlap the previous tick.
WEEKLY_RERUN_DAYS = 7


def _refresh_rerun_days(cadence: Refresh, rerun_days: int) -> int:
    """Days before the current partition a refresh reads again: at least a
    full week when scheduled weekly so consecutive ticks overlap."""
    if cadence.refresh == "weekly":
        return max(rerun_days, WEEKLY_RERUN_DAYS)
    return rerun_days


def _resume_window_start(
    instance: dg.DagsterInstance,
    daily: dg.DailyPartitionsDefinition,
    window: tuple[str | None, Sequence[str]],
    key: dg.AssetKey,
) -> str | None:
    """Earliest day in ``window[1][:-1]`` where recovery for ``key`` starts:
    ``window[1][0]`` when the immediately preceding day is complete or when
    ``key`` has started loading (materialized in ``window[1]``, including
    today) and either ``window[0] is None`` (``history_start``) or a partition
    before ``window[1][0]`` materialized; else its earliest materialized day in
    ``window[1][:-1]``."""
    preceding, span = window
    recent = span[:-1]
    materialized = instance.get_materialized_partitions(key)
    if (
        preceding is not None
        and preceding in materialized
        and preceding in complete_days(instance, daily, key, (preceding,))
    ):
        return recent[0]
    started = [part for part in materialized if span[0] <= part <= span[-1]]
    if not started:
        return None
    if preceding is None or any(part < span[0] for part in materialized):
        return recent[0]
    prior = [part for part in started if part <= recent[-1]]
    return min(prior) if prior else None


def _asset_resume_day(
    instance: dg.DagsterInstance,
    daily: dg.DailyPartitionsDefinition,
    window: tuple[str | None, Sequence[str]],
    key: dg.AssetKey,
) -> str | None:
    """Earliest day in ``window[1][:-1]`` that ``key`` still needs once it has
    started in ``window[1]``, or None when nothing before today needs recovery."""
    _, span = window
    recent = span[:-1]
    if not recent:
        return None
    start = _resume_window_start(instance, daily, window, key)
    if start is None:
        return None
    candidates = [day for day in recent if day >= start]
    complete = complete_days(instance, daily, key, candidates)
    for day in candidates:
        if day not in complete:
            return day
    return None


def _refresh_start(
    instance: dg.DagsterInstance,
    daily: dg.DailyPartitionsDefinition,
    window: tuple[str | None, Sequence[str]],
    windowed: Iterable[dg.AssetKey],
) -> str | None:
    """Earliest day in ``window[1][:-1]`` that any started windowed asset
    still needs before today, or None when none needs recovery."""
    found = [
        day
        for key in windowed
        if (day := _asset_resume_day(instance, daily, window, key)) is not None
    ]
    return min(found) if found else None


def refresh_schedule(
    source: WindowedSource,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition | None,
    time_zone: str,
) -> dg.ScheduleDefinition:
    """``<job without _load>_refresh_schedule``: one run of every table but
    the weekly ones, for the current partition and the ``rerun_days`` before
    it (at least seven days when scheduled weekly, and extending back to any
    incomplete or missed prior partition within its recovery cap; beyond that
    cap it runs its normal window while ``gap_free()`` withholds coverage over
    the gap) when the source has windowed tables, stopped at first."""
    job = plan.job.name
    cadence = plan.schedule or Refresh("daily")
    rerun_days = _refresh_rerun_days(cadence, plan.rerun_days)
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
        default_first = keys[max(0, len(keys) - 1 - rerun_days)]
        max_span = max(plan.days_per_run, rerun_days + 1, WEEKLY_RERUN_DAYS)
        window_start = max(0, len(keys) - 1 - max_span)
        preceding = keys[window_start - 1] if window_start > 0 else None
        recovery = _refresh_start(
            context.instance,
            daily,
            (preceding, keys[window_start:]),
            windowed_keys(source).values(),
        )
        since = None
        if plan.incremental and recovery is None:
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
        first = default_first if recovery is None else min(default_first, recovery)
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
