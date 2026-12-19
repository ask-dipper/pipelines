"""The schedules of the reference Dagster consumer (``kit.partitioned``):
a source's live refresh, an optional daily audit when the refresh runs faster
than daily on windowed tables, and an optional Sunday weekly audit for slow
snapshots or long-window rereads (ADR 0077)."""

from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import UTC, timedelta

import dagster as dg
from analytics_client_config import TIMED, Refresh
from analytics_client_config.run_tags import READ_FROM
from dagster._core.definitions.unresolved_asset_job_definition import (
    UnresolvedAssetJobDefinition,
)

from analytics_ingestion.kit.calendar_ticks import Timer, audit_schedule_name
from analytics_ingestion.kit.dagster import (
    BACKGROUND_PRIORITY,
    NIGHTLY_HOUR,
    REFRESH_HOUR,
    REFRESH_PRIORITY,
    ScheduleSpec,
    audit_schedule_tags,
    cadence_tags,
    cron,
    load_job,
    refresh_off,
    refresh_schedule,
    tick,
)
from analytics_ingestion.kit.incremental import read_on_from
from analytics_ingestion.kit.plan import Plan, table_keys, windowed_keys
from analytics_ingestion.kit.recovery import TickDays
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
    job = plan.job_name
    cadence = plan.schedule or Refresh("daily")
    chosen = _non_weekly_selection(source, plan.slots.weekly)
    audited = _narrow_selection(source, plan.slots.weekly)

    name = audit_schedule_name(job, "daily")
    audit = cadence.audits.daily
    timer = Timer(
        cron("daily", name, REFRESH_HOUR, at=audit.at if audit else None),
        time_zone,
        audit.calendar if audit else None,
    )

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> dg.RunRequest | dg.SkipReason:
        if skip := refresh_off(context, job) or timer.skip(context, name):
            return skip
        now = tick(context)
        keys = daily.get_partition_keys(current_time=now)
        if not keys:
            return dg.SkipReason("Before the source's first day")
        days = TickDays(daily, keys, plan)
        first, last = days.daily_audit_range(context.instance, audited)
        request = dg.RunRequest(
            run_key=f"{job}:daily_audit:{now.isoformat()}",
            asset_selection=chosen,
            tags={RANGE_START: first, RANGE_END: last, **BACKGROUND_PRIORITY},
        )
        return timer.request(context, name, request)

    return dg.ScheduleDefinition(
        name=name,
        job_name=job,
        description=daily_audit_description(source, plan),
        cron_schedule=timer.cron,
        execution_timezone=timer.zone,
        execution_fn=evaluate,
        tags={
            **audit_schedule_tags(source.name, "daily", plan.schedule_setting),
            **timer.tags,
        },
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
    job = plan.job_name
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

    name = audit_schedule_name(job, "weekly")
    audit = cadence.audits.weekly
    timer = Timer(
        cron("weekly", name, NIGHTLY_HOUR, at=audit.at if audit else None),
        time_zone,
        audit.calendar if audit else None,
    )

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> dg.RunRequest | dg.SkipReason:
        if skip := refresh_off(context, job) or timer.skip(context, name):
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
        request = dg.RunRequest(
            run_key=run_key,
            asset_selection=list(weekly.values()),
            tags={**span, **tags},
        )
        return timer.request(context, name, request)

    return dg.ScheduleDefinition(
        name=name,
        job_name=job,
        description=weekly_audit_description(plan),
        cron_schedule=timer.cron,
        execution_timezone=timer.zone,
        execution_fn=evaluate,
        tags={
            **audit_schedule_tags(source.name, "weekly", plan.schedule_setting),
            **timer.tags,
        },
        default_status=dg.DefaultScheduleStatus.RUNNING,
    )


def _incremental_tags(
    instance: dg.DagsterInstance,
    daily: dg.DailyPartitionsDefinition,
    windowed: list[dg.AssetKey],
    first: str,
) -> dict[str, str]:
    """Resume from the last read when every selected table has one."""
    began = daily.time_window_for_partition_key(first).start
    since = read_on_from(instance, windowed, (first, began.astimezone(UTC)))
    return {} if since is None else {READ_FROM: since.isoformat()}


def plan_schedules(
    source: WindowedSource,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition | None,
    time_zone: str,
) -> list[dg.ScheduleDefinition]:
    """The refresh and optional daily and weekly audit schedules for ``plan``."""
    if plan.schedule is None:
        return []
    narrow = daily is not None and plan.schedule.refresh not in TIMED
    excluded = plan.slots.weekly | plan.slots.daily if narrow else plan.slots.weekly
    windowed = _narrow_selection(source, excluded)
    chosen = windowed if narrow else _non_weekly_selection(source, plan.slots.weekly)

    def requests(
        context: dg.ScheduleEvaluationContext,
    ) -> Iterator[dg.RunRequest | dg.SkipReason]:
        if narrow and not windowed:
            yield dg.SkipReason("The daily audit reads every table of this job")
            return
        now = tick(context)
        run_key = f"{plan.job_name}:{now.isoformat()}"
        if daily is None:
            yield dg.RunRequest(
                run_key=run_key, asset_selection=chosen, tags=REFRESH_PRIORITY
            )
            return
        keys = daily.get_partition_keys(current_time=now)
        if not keys:
            yield dg.SkipReason("Before the source's first day")
            return
        days = TickDays(daily, keys, plan)
        ranges = days.refresh_ranges(context.instance, windowed, narrow=narrow)
        for index, (first, last) in enumerate(ranges):
            tags = {RANGE_START: first, RANGE_END: last, **REFRESH_PRIORITY}
            if narrow and plan.incremental:
                tags.update(_incremental_tags(context.instance, daily, windowed, first))
            # A repair reads only windowed tables. Snapshots travel with
            # the usual run, which is always last.
            repair = index < len(ranges) - 1
            yield dg.RunRequest(
                run_key=f"{run_key}:repair" if repair else run_key,
                asset_selection=windowed if repair else chosen,
                tags=tags,
            )

    spec = ScheduleSpec(
        plan.job_name,
        cadence_tags(source.name, plan.schedule_setting),
        refresh_description(source, plan, narrow=narrow),
    )
    timers = [refresh_schedule(spec, plan.schedule, time_zone, requests)]
    if narrow:
        assert daily is not None
        timers.append(daily_audit_schedule(source, plan, daily, time_zone))
    if plan.slots.weekly or plan.slots.weekly_days:
        timers.append(weekly_audit_schedule(source, plan, daily, time_zone))
    return timers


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
    assert plan.table_schedules is not None
    keys = table_keys(source)
    prefix = plan.job_name.removesuffix("_load")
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
        own = plan.table_schedules.get(table.name)
        cadence = own or plan.schedule
        if cadence is None:
            continue
        # Discovery tags must point to the setting that supplied the cadence.
        block = f"sources.{source.name}.tables.{table.name}" if own else None
        if context.daily is not None and table.windowed:
            sliced_plan = replace(
                plan,
                job_name=job_name,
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
        else:
            spec = ScheduleSpec(
                job_name,
                cadence_tags(source.name, block),
                table_refresh_description(source, table.name),
            )
            timers.append(refresh_schedule(spec, cadence, context.time_zone))
    return jobs, timers
