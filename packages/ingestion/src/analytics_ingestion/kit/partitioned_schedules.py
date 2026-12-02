"""The schedules of the reference Dagster consumer (``kit.partitioned``):
a source's refresh, and its weekly run of the tables too slow to read every
day or whose late data outlasts the refresh's rereads."""

from collections.abc import Iterable, Iterator, Sequence
from datetime import UTC, timedelta

import dagster as dg
from analytics_client_config import Refresh

from analytics_ingestion.kit.dagster import (
    ACTIVE,
    BACKGROUND_PRIORITY,
    NIGHTLY_HOUR,
    REFRESH_PRIORITY,
    cadence_tags,
    cron,
    refresh_cron,
    tick,
)
from analytics_ingestion.kit.incremental import READ_FROM, last_read, read_on_from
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


def _asset_resume_index(
    instance: dg.DagsterInstance,
    daily: dg.DailyPartitionsDefinition,
    keys: Sequence[str],
    key: dg.AssetKey,
) -> int | None:
    """Index in ``keys`` of the earliest partition ``key`` still needs before
    ``keys[-1]``, or None when ``key`` has no prior materialization."""
    today = keys[-1]
    prior = [
        part
        for part in instance.get_materialized_partitions(key)
        if keys[0] <= part < today
    ]
    if not prior:
        return None
    last = max(prior)
    pos = keys.index(last)
    end = daily.time_window_for_partition_key(last).end.astimezone(UTC)
    read = last_read(
        instance, dg.AssetRecordsFilter(asset_key=key, asset_partitions=[last])
    )
    if read is None or read < end:
        return pos
    return pos + 1


def _refresh_start(
    instance: dg.DagsterInstance,
    daily: dg.DailyPartitionsDefinition,
    keys: Sequence[str],
    windowed: Iterable[dg.AssetKey],
) -> int | None:
    """Earliest index in ``keys`` that any materialized windowed asset still
    needs before ``keys[-1]``, or None when none has loaded yet."""
    found = [
        pos
        for key in windowed
        if (pos := _asset_resume_index(instance, daily, keys, key)) is not None
    ]
    return min(found) if found else None


def _refresh_first(
    default_first: int,
    recovery: int | None,
    last_index: int,
    max_span: int,
) -> int:
    """First partition index for a refresh: pull back to ``recovery`` when it
    is older than ``default_first`` and within ``max_span`` days of today."""
    if (
        recovery is not None
        and recovery < default_first
        and last_index - recovery <= max_span
    ):
        return recovery
    return default_first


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
        default_first = max(0, len(keys) - 1 - rerun_days)
        recovery = _refresh_start(
            context.instance, daily, keys, windowed_keys(source).values()
        )
        max_span = max(plan.days_per_run, rerun_days + 1, WEEKLY_RERUN_DAYS)
        first_idx = _refresh_first(default_first, recovery, len(keys) - 1, max_span)
        yield dg.RunRequest(
            run_key=run_key,
            asset_selection=chosen,
            tags={
                RANGE_START: keys[first_idx],
                RANGE_END: keys[-1],
                **REFRESH_PRIORITY,
            },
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
