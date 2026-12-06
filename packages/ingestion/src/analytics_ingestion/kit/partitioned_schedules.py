"""The schedules of the reference Dagster consumer (``kit.partitioned``):
a source's live refresh, an optional daily audit when the refresh runs faster
than daily on windowed tables, and an optional Sunday weekly audit for slow
snapshots or long-window rereads (ADR 0077)."""

from collections.abc import Iterable, Iterator, Sequence
from datetime import UTC, timedelta

import dagster as dg
from analytics_client_config import TIMED, Refresh
from analytics_client_config.lanes import allowed
from dagster._core.definitions.unresolved_asset_job_definition import (
    UnresolvedAssetJobDefinition,
)

from analytics_ingestion.kit.dagster import (
    ACTIVE,
    BACKGROUND_PRIORITY,
    NIGHTLY_HOUR,
    REFRESH_HOUR,
    REFRESH_PRIORITY,
    audit_schedule_tags,
    cadence_tags,
    cron,
    load_job,
    refresh_cron,
    schedule_tags,
    tick,
)
from analytics_ingestion.kit.incremental import READ_FROM, complete_days, read_on_from
from analytics_ingestion.kit.plan import Plan, first_gap, table_keys, windowed_keys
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
    window: tuple[str | None, Sequence[str]],
    key: dg.AssetKey,
) -> str | None:
    """Earliest day in ``window[1][:-1]`` where recovery for ``key`` starts:
    ``window[1][0]`` when ``window[0]`` materialized, or when ``key`` has
    started loading (materialized in ``window[1]``, including today) and either
    ``window[0] is None`` (``history_start``) or an earlier partition
    materialized; else its earliest materialized day in ``window[1][:-1]``. Any
    materialized predecessor counts as started while ``gap_free()`` still
    withholds coverage past an incomplete predecessor."""
    preceding, span = window
    recent = span[:-1]
    materialized = instance.get_materialized_partitions(key)
    if preceding is not None and preceding in materialized:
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
    start = _resume_window_start(instance, window, key)
    if start is None:
        return None
    candidates = [day for day in recent if day >= start]
    complete = complete_days(instance, daily, key, candidates)
    for day in candidates:
        if day not in complete:
            return day
    return None


def _refresh_start(
    context: dg.ScheduleEvaluationContext,
    daily: dg.DailyPartitionsDefinition,
    span_days: int,
    windowed: Iterable[dg.AssetKey],
) -> str | None:
    """Earliest day before today that any started windowed asset still needs:
    an incomplete day in the last ``span_days``, or a hole anywhere after its
    first loaded day. None when none needs recovery."""
    instance = context.instance
    keys = daily.get_partition_keys(current_time=tick(context))
    window = _recovery_span(keys, span_days)
    found: list[str] = []
    for key in windowed:
        if (day := _asset_resume_day(instance, daily, window, key)) is not None:
            found.append(day)
        if hole := first_gap(instance.get_materialized_partitions(key), keys):
            found.append(hole)
    return min(found) if found else None


def _range(keys: Sequence[str], first: str, before: int) -> tuple[str, str]:
    """``first`` through today, or through ``before`` days after ``first``
    when today is further: a run reads at most ``before`` days besides the
    current one, as a refresh does, and the next tick goes on from there."""
    start = keys.index(first)
    return first, keys[min(len(keys) - 1, start + before)]


def _recovery_span(
    keys: Sequence[str], span_days: int
) -> tuple[str | None, Sequence[str]]:
    window_start = max(0, len(keys) - 1 - span_days)
    preceding = keys[window_start - 1] if window_start > 0 else None
    return preceding, keys[window_start:]


def _non_weekly_selection(
    source: WindowedSource, weekly: frozenset[str]
) -> list[dg.AssetKey] | None:
    weekly_keys = table_keys(source, (t for t in source.tables if t.name in weekly))
    if not weekly_keys:
        return None
    return [k for k in table_keys(source).values() if k not in weekly_keys.values()]


def _narrow_selection(
    source: WindowedSource, weekly: frozenset[str]
) -> list[dg.AssetKey]:
    weekly_keys = table_keys(source, (t for t in source.tables if t.name in weekly))
    return [k for k in windowed_keys(source).values() if k not in weekly_keys.values()]


def _narrow_request(
    context: dg.ScheduleEvaluationContext,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition,
    selection: list[dg.AssetKey],
) -> dg.RunRequest | dg.SkipReason:
    now = tick(context)
    keys = daily.get_partition_keys(current_time=now)
    if not keys:
        return dg.SkipReason("Before the source's first day")
    today = keys[-1]
    span_days = max(plan.days_per_run, plan.rerun_days + 1, WEEKLY_RERUN_DAYS)
    recovery = _refresh_start(context, daily, span_days, selection)
    first, last = _range(
        keys, today if recovery is None else recovery, plan.days_per_run
    )
    tags = {RANGE_START: first, RANGE_END: last, **REFRESH_PRIORITY}
    if plan.incremental and selection:
        began = daily.time_window_for_partition_key(first).start
        since = read_on_from(
            context.instance, selection, (first, began.astimezone(UTC))
        )
        if since is not None:
            tags[READ_FROM] = since.isoformat()
    return dg.RunRequest(
        run_key=f"{plan.job.name}:{now.isoformat()}",
        asset_selection=selection,
        tags=tags,
    )


def _full_refresh_request(
    context: dg.ScheduleEvaluationContext,
    source: WindowedSource,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition | None,
) -> dg.RunRequest | dg.SkipReason:
    now = tick(context)
    run_key = f"{plan.job.name}:{now.isoformat()}"
    chosen = _non_weekly_selection(source, plan.weekly)
    if daily is None:
        return dg.RunRequest(
            run_key=run_key, asset_selection=chosen, tags=REFRESH_PRIORITY
        )
    keys = daily.get_partition_keys(current_time=now)
    if not keys:
        return dg.SkipReason("Before the source's first day")
    cadence = plan.schedule or Refresh("daily")
    rerun_days = _refresh_rerun_days(cadence, plan.rerun_days)
    default_first = keys[max(0, len(keys) - 1 - rerun_days)]
    span_days = max(plan.days_per_run, rerun_days + 1, WEEKLY_RERUN_DAYS)
    recovery = _refresh_start(context, daily, span_days, windowed_keys(source).values())
    first = default_first if recovery is None else min(default_first, recovery)
    first, last = _range(keys, first, max(plan.days_per_run, rerun_days))
    return dg.RunRequest(
        run_key=run_key,
        asset_selection=chosen,
        tags={RANGE_START: first, RANGE_END: last, **REFRESH_PRIORITY},
    )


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
    narrow_selection = _narrow_selection(source, plan.weekly) if narrow else []

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> Iterator[dg.RunRequest | dg.SkipReason]:
        if context.instance.get_run_records(
            filters=dg.RunsFilter(job_name=job, statuses=ACTIVE), limit=1
        ):
            yield dg.SkipReason(f"A {job} run is queued, running or canceling")
            return
        if narrow:
            assert daily is not None
            yield _narrow_request(context, plan, daily, narrow_selection)
            return
        yield _full_refresh_request(context, source, plan, daily)

    name = f"{job.removesuffix('_load')}_refresh_schedule"
    return dg.ScheduleDefinition(
        name=name,
        job_name=job,
        description=refresh_description(source, plan, narrow=narrow),
        cron_schedule=refresh_cron(cadence, name),
        execution_timezone=time_zone,
        execution_fn=evaluate,
        tags=cadence_tags(source.name),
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
    table over today and ``rerun_days``, queuing behind running loads."""
    job = plan.job.name
    cadence = plan.schedule or Refresh("daily")
    chosen = _non_weekly_selection(source, plan.weekly)

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> dg.RunRequest | dg.SkipReason:
        now = tick(context)
        keys = daily.get_partition_keys(current_time=now)
        if not keys:
            return dg.SkipReason("Before the source's first day")
        default_first = keys[max(0, len(keys) - 1 - plan.rerun_days)]
        span_days = max(plan.days_per_run, plan.rerun_days + 1, WEEKLY_RERUN_DAYS)
        recovery = _refresh_start(
            context, daily, span_days, windowed_keys(source).values()
        )
        first = default_first if recovery is None else min(default_first, recovery)
        first, last = _range(keys, first, max(plan.days_per_run, plan.rerun_days))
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
        tags=audit_schedule_tags(source.name, "daily"),
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )


def weekly_audit_schedule(
    source: WindowedSource,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition | None,
    time_zone: str,
) -> dg.ScheduleDefinition:
    """``<job without _load>_weekly_audit_schedule``: one run early each
    Sunday (or ``schedule.audits.weekly.at``) of the weekly tables and the
    windowed tables reread weekly, over today and the longest reread span,
    queuing behind a running load."""
    job = plan.job.name
    cadence = plan.schedule or Refresh("daily")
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
        run_key = f"{job}:weekly_audit:{now.isoformat()}"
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

    name = f"{job.removesuffix('_load')}_weekly_audit_schedule"
    at = cadence.audits.weekly.at if cadence.audits.weekly else None
    return dg.ScheduleDefinition(
        name=name,
        job_name=job,
        description=weekly_audit_description(plan),
        cron_schedule=cron("weekly", name, NIGHTLY_HOUR, at=at),
        execution_timezone=time_zone,
        execution_fn=evaluate,
        tags=audit_schedule_tags(source.name, "weekly"),
        default_status=dg.DefaultScheduleStatus.STOPPED,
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
    if plan.weekly or plan.weekly_rereads:
        timers.append(weekly_audit_schedule(source, plan, daily, time_zone))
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
        description=table_refresh_description(source, table),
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
