"""The schedules of the reference Dagster consumer (``kit.partitioned``):
a source's live refresh, an optional daily audit when the refresh runs faster
than daily on windowed tables, and an optional Sunday weekly audit for slow
snapshots or long-window rereads (ADR 0077)."""

from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import UTC, timedelta

import dagster as dg
from analytics_client_config import TIMED, Refresh
from analytics_client_config.lanes import allowed
from dagster._core.definitions.unresolved_asset_job_definition import (
    UnresolvedAssetJobDefinition,
)

from analytics_ingestion.kit.dagster import (
    BACKGROUND_PRIORITY,
    NIGHTLY_HOUR,
    REFRESH_HOUR,
    REFRESH_PRIORITY,
    Load,
    ScheduleSpec,
    audit_schedule_tags,
    busy,
    cadence_tags,
    cron,
    load_job,
    refresh_cron,
    refresh_off,
    schedule_tags,
    tick,
)
from analytics_ingestion.kit.dagster import refresh_schedule as job_refresh_schedule
from analytics_ingestion.kit.incremental import READ_FROM, read_on_from
from analytics_ingestion.kit.plan import (
    WEEKLY_RERUN_DAYS,
    Plan,
    table_keys,
    windowed_keys,
)
from analytics_ingestion.kit.recovery import (
    TickDays,
    day_range,
    lookback_start,
    tick_spans,
)
from analytics_ingestion.kit.schedule_descriptions import (
    daily_audit_description,
    refresh_description,
    table_refresh_description,
    weekly_audit_description,
)
from analytics_ingestion.kit.windowed import WindowedSource

RANGE_START = "dagster/asset_partition_range_start"
RANGE_END = "dagster/asset_partition_range_end"
# Run monitoring stops a weekly run after a day.
WEEKLY_MAX_RUNTIME = timedelta(days=1)


def _non_weekly_selection(
    source: WindowedSource, weekly: frozenset[str]
) -> list[dg.AssetKey] | None:
    weekly_keys = table_keys(source, (t for t in source.tables if t.name in weekly))
    if not weekly_keys:
        return None
    return [k for k in table_keys(source).values() if k not in weekly_keys.values()]


def _narrow_selection(
    source: WindowedSource, exclude: frozenset[str]
) -> list[dg.AssetKey]:
    excluded = table_keys(source, (t for t in source.tables if t.name in exclude))
    return [k for k in windowed_keys(source).values() if k not in excluded.values()]


def _narrow_requests(
    context: dg.ScheduleEvaluationContext,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition,
    selection: list[dg.AssetKey],
) -> Iterator[dg.RunRequest | dg.SkipReason]:
    now = tick(context)
    keys = daily.get_partition_keys(current_time=now)
    if not keys:
        yield dg.SkipReason("Before the source's first day")
        return
    span_days = max(plan.days_per_run, plan.rerun_days + 1, WEEKLY_RERUN_DAYS)
    days = TickDays(daily, keys, span_days, plan.days_per_run)
    ranges = tick_spans(context.instance, days, selection, keys[-1])
    for index, (first, last) in enumerate(ranges):
        tags = {RANGE_START: first, RANGE_END: last, **REFRESH_PRIORITY}
        if plan.incremental and selection:
            began = daily.time_window_for_partition_key(first).start
            since = read_on_from(
                context.instance, selection, (first, began.astimezone(UTC))
            )
            if since is not None:
                tags[READ_FROM] = since.isoformat()
        repairs = index < len(ranges) - 1
        yield dg.RunRequest(
            run_key=f"{plan.job.name}:{now.isoformat()}{':repair' if repairs else ''}",
            asset_selection=selection,
            tags=tags,
        )


def _full_refresh_requests(
    context: dg.ScheduleEvaluationContext,
    source: WindowedSource,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition | None,
) -> Iterator[dg.RunRequest | dg.SkipReason]:
    """The tick's usual run, and before it, when an older day still needs
    reading, a run of the windowed tables from there."""
    now = tick(context)
    run_key = f"{plan.job.name}:{now.isoformat()}"
    chosen = _non_weekly_selection(source, plan.slots.weekly)
    if daily is None:
        yield dg.RunRequest(
            run_key=run_key, asset_selection=chosen, tags=REFRESH_PRIORITY
        )
        return
    keys = daily.get_partition_keys(current_time=now)
    if not keys:
        yield dg.SkipReason("Before the source's first day")
        return
    rerun_days = plan.refresh_rerun_days
    default_first = keys[max(0, len(keys) - 1 - rerun_days)]
    span_days = max(plan.days_per_run, rerun_days + 1, WEEKLY_RERUN_DAYS)
    windowed = _narrow_selection(source, plan.slots.weekly)
    days = TickDays(daily, keys, span_days, max(plan.days_per_run, rerun_days))
    ranges = tick_spans(context.instance, days, windowed, default_first)
    for index, (first, last) in enumerate(ranges):
        tags = {RANGE_START: first, RANGE_END: last, **REFRESH_PRIORITY}
        if index < len(ranges) - 1:
            yield dg.RunRequest(
                run_key=f"{run_key}:repair", asset_selection=windowed, tags=tags
            )
        else:
            yield dg.RunRequest(run_key=run_key, asset_selection=chosen, tags=tags)


def refresh_schedule(
    source: WindowedSource,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition | None,
    time_zone: str,
) -> dg.ScheduleDefinition:
    """``<job without _load>_refresh_schedule``, stopped at first. When
    scheduled faster than daily on a windowed source, runs narrow today-only
    refreshes of windowed tables (with automatic missed-day recovery and
    optional ``READ_FROM``). Otherwise runs snapshots and windowed rereads."""
    job = plan.job.name
    cadence = plan.schedule or Refresh("daily")
    narrow = daily is not None and cadence.refresh not in TIMED
    slow = plan.slots.weekly | plan.slots.daily
    narrow_selection = _narrow_selection(source, slow) if narrow else []

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> Iterator[dg.RunRequest | dg.SkipReason]:
        if (skip := busy(context, job)) is not None:
            yield skip
            return
        if narrow and not narrow_selection:
            yield dg.SkipReason("The daily audit reads every table of this job")
            return
        if narrow:
            assert daily is not None
            yield from _narrow_requests(context, plan, daily, narrow_selection)
            return
        yield from _full_refresh_requests(context, source, plan, daily)

    name = f"{job.removesuffix('_load')}_refresh_schedule"
    return dg.ScheduleDefinition(
        name=name,
        job_name=job,
        description=refresh_description(source, plan, narrow=narrow),
        cron_schedule=refresh_cron(cadence, name),
        execution_timezone=time_zone,
        execution_fn=evaluate,
        tags=cadence_tags(source.name, plan.schedule_setting),
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )


def daily_audit_schedule(
    source: WindowedSource,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition,
    time_zone: str,
) -> dg.ScheduleDefinition:
    """``<job without _load>_daily_audit_schedule``: one full run each day
    (at ``REFRESH_HOUR`` or ``schedule.audits.daily.at``) of every non-weekly
    table over today and ``rerun_days``, queuing behind running loads. It
    starts running and skips while the refresh schedule is off."""
    job = plan.job.name
    cadence = plan.schedule or Refresh("daily")
    chosen = _non_weekly_selection(source, plan.slots.weekly)
    audited = _narrow_selection(source, plan.slots.weekly)

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> dg.RunRequest | dg.SkipReason:
        if (skip := refresh_off(context, job)) is not None:
            return skip
        now = tick(context)
        keys = daily.get_partition_keys(current_time=now)
        if not keys:
            return dg.SkipReason("Before the source's first day")
        default_first = keys[max(0, len(keys) - 1 - plan.rerun_days)]
        span_days = max(plan.days_per_run, plan.rerun_days + 1, WEEKLY_RERUN_DAYS)
        before = max(plan.days_per_run, plan.rerun_days)
        days = TickDays(daily, keys, span_days, before)
        recovery = lookback_start(context.instance, days, audited)
        first = default_first if recovery is None else min(default_first, recovery)
        first, last = day_range(keys, first, before)
        return dg.RunRequest(
            run_key=f"{job}:daily_audit:{now.isoformat()}",
            asset_selection=chosen,
            tags={RANGE_START: first, RANGE_END: last, **BACKGROUND_PRIORITY},
        )

    name = f"{job.removesuffix('_load')}_daily_audit_schedule"
    at = cadence.audits.daily.at if cadence.audits.daily else None
    return dg.ScheduleDefinition(
        name=name,
        job_name=job,
        description=daily_audit_description(source, plan),
        cron_schedule=cron("daily", name, REFRESH_HOUR, at=at),
        execution_timezone=time_zone,
        execution_fn=evaluate,
        tags=audit_schedule_tags(source.name, "daily", plan.schedule_setting),
        default_status=dg.DefaultScheduleStatus.RUNNING,
    )


def weekly_audit_schedule(
    source: WindowedSource,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition | None,
    time_zone: str,
) -> dg.ScheduleDefinition:
    """``<job without _load>_weekly_audit_schedule``: one run early each
    Sunday (or ``schedule.audits.weekly.at``) of the weekly tables and the
    windowed tables read weekly, over today and the longest span of days any
    of them asks for, or from the last day a windowed table that only this
    audit reads has loaded, when a missed Sunday left that earlier. It queues
    behind a running load, starts running and skips while the refresh
    schedule is off."""
    job = plan.job.name
    cadence = plan.schedule or Refresh("daily")
    slots = plan.slots
    chosen = slots.weekly | slots.weekly_days.keys()
    weekly = table_keys(source, (t for t in source.tables if t.name in chosen))
    only_weekly = [weekly[name] for name in slots.weekly & slots.weekly_days.keys()]
    days = max(slots.weekly_days.values(), default=0)
    tags = {
        "dagster/max_runtime": str(int(WEEKLY_MAX_RUNTIME.total_seconds())),
        **BACKGROUND_PRIORITY,
    }

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> dg.RunRequest | dg.SkipReason:
        if (skip := refresh_off(context, job)) is not None:
            return skip
        now = tick(context)
        run_key = f"{job}:weekly_audit:{now.isoformat()}"
        span: dict[str, str] = {}
        if daily is not None and slots.weekly_days:
            keys = daily.get_partition_keys(current_time=now)
            if not keys:
                return dg.SkipReason("Before the source's first day")
            first = keys[max(0, len(keys) - 1 - days)]
            for key in only_weekly:
                loaded = context.instance.get_materialized_partitions(key)
                first = min(first, max(loaded, default=first))
            span = {RANGE_START: first, RANGE_END: keys[-1]}
        return dg.RunRequest(
            run_key=run_key,
            asset_selection=list(weekly.values()),
            tags={**span, **tags},
        )

    name = f"{job.removesuffix('_load')}_weekly_audit_schedule"
    at = cadence.audits.weekly.at if cadence.audits.weekly else None
    return dg.ScheduleDefinition(
        name=name,
        job_name=job,
        description=weekly_audit_description(plan),
        cron_schedule=cron("weekly", name, NIGHTLY_HOUR, at=at),
        execution_timezone=time_zone,
        execution_fn=evaluate,
        tags=audit_schedule_tags(source.name, "weekly", plan.schedule_setting),
        default_status=dg.DefaultScheduleStatus.RUNNING,
    )


def plan_schedules(
    source: WindowedSource,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition | None,
    time_zone: str,
) -> list[dg.ScheduleDefinition]:
    """The refresh and optional daily and weekly audit schedules for ``plan``."""
    if plan.schedule is None:
        return []
    timers = [refresh_schedule(source, plan, daily, time_zone)]
    if daily is not None and plan.schedule.refresh not in TIMED:
        timers.append(daily_audit_schedule(source, plan, daily, time_zone))
    if plan.slots.weekly or plan.slots.weekly_days:
        timers.append(weekly_audit_schedule(source, plan, daily, time_zone))
    return timers


def table_refresh_schedule(
    source: WindowedSource,
    plan: Plan,
    table: str,
    time_zone: str,
) -> dg.ScheduleDefinition | None:
    """``<job without _load>_refresh_schedule`` for a single table's job,
    stopped at first. Its tags name the setting in force (ADR 0081): the
    table's own ``sources.<source>.tables.<table>.schedule``, or else the
    source's ``sources.<source>.schedule``, which it inherits."""
    if plan.table_schedules is None:
        return None
    own = plan.table_schedules.get(table)
    cadence = own or plan.schedule
    if cadence is None:
        return None
    job = f"{plan.job.name.removesuffix('_load')}_{table}_load"
    block = f"sources.{source.name}" + (f".tables.{table}" if own else "")
    tags = schedule_tags(block, allowed(source.name.split(".")[0]))
    spec = ScheduleSpec(job, tags, table_refresh_description(source, table))
    return job_refresh_schedule(spec, cadence, time_zone)


@dataclass(frozen=True)
class TableJobContext:
    """Shared tags, daily partitions and time zone for per-table jobs."""

    tags: dict[str, str]
    daily: dg.DailyPartitionsDefinition | None
    time_zone: str


def table_definitions(
    source: WindowedSource,
    plan: Plan,
    context: TableJobContext,
) -> tuple[list[UnresolvedAssetJobDefinition], list[dg.ScheduleDefinition]]:
    """One startable job and optional schedules per listed table of ``source``
    (ADR 0081). Companion snapshots that prune a table travel with its job."""
    keys = table_keys(source)
    prefix = plan.job.name.removesuffix("_load")
    jobs: list[UnresolvedAssetJobDefinition] = []
    timers: list[dg.ScheduleDefinition] = []
    for table in source.tables:
        if table.prunes is not None:
            continue
        group = (table, *(t for t in source.tables if t.prunes == table.name))
        group_names = {t.name for t in group}
        job_name = f"{prefix}_{table.name}_load"
        about = f"Load {source.name}.{table.name}."
        selection = dg.AssetSelection.assets(*(keys[t.name] for t in group))
        jobs.append(load_job(job_name, selection, context.tags, about))
        own = (
            None
            if plan.table_schedules is None
            else plan.table_schedules.get(table.name)
        )
        cadence = own or plan.schedule
        if cadence is None:
            continue
        if context.daily is not None and table.windowed:
            block = f"sources.{source.name}" + (f".tables.{table.name}" if own else "")
            sliced_plan = replace(
                plan,
                job=Load(job_name, plan.job.dataset),
                schedule=cadence,
                slots=plan.slots.only(frozenset(group_names)),
                table_schedules=None,
                schedule_setting=block,
                rows=f"{source.name}.{table.name}",
            )
            sliced_source = replace(source, tables=group)
            timers.extend(
                plan_schedules(
                    sliced_source, sliced_plan, context.daily, context.time_zone
                )
            )
        elif (
            timer := table_refresh_schedule(source, plan, table.name, context.time_zone)
        ) is not None:
            timers.append(timer)
    return jobs, timers
