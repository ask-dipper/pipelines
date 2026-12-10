"""How the reference Dagster consumer runs one source (``kit.partitioned``):
its ``Plan``, and the asset key of each of the source's tables."""

from bisect import bisect_right
from collections.abc import Iterable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta

import dagster as dg
from analytics_client_config import Refresh

from analytics_ingestion.kit.dagster import DEFAULT_MAX_RUNTIME, Load
from analytics_ingestion.kit.incremental import complete_days
from analytics_ingestion.kit.windowed import Table, WindowedSource

# Default days a backfill or plain catch-up run reads as one window: fewer
# runs to start than one a day, few enough days to fit a load's max runtime.
DAYS_PER_RUN = 7
# A weekly refresh runs every seven days, so it reads at least the last seven
# days before the current partition to overlap the previous tick.
WEEKLY_RERUN_DAYS = 7


@dataclass(frozen=True)
class Plan:
    """How this client runs a source: its first day, its job and the
    client.yaml ``schedule``. A source of snapshot tables only has no first
    day; its reads start at the Unix epoch."""

    first_day: date | None
    job: Load
    schedule: Refresh | None
    # Days before the current one that each scheduled run reads again.
    rerun_days: int = 1
    # Most days one backfill or plain catch-up run reads as one window.
    days_per_run: int = DAYS_PER_RUN
    max_runtime: timedelta = DEFAULT_MAX_RUNTIME
    # The settings file's name, when it is not the source's, such as
    # ``shopify`` for every Shopify source.
    settings: str | None = None
    # Whether scheduled runs after a day's first read on from the last one.
    incremental: bool = False
    # Windowed tables a faster-than-daily refresh leaves to the daily audit.
    daily: frozenset[str] = frozenset()
    # Snapshot tables the refresh leaves to a weekly run of their own.
    weekly: frozenset[str] = frozenset()
    # Whether snapshot tables that prune a windowed table (``Table.prunes``)
    # run on the weekly audit instead of every daily run.
    prune_weekly: bool = False
    # Windowed tables the weekly run reads again, each over this many days
    # before the current one; one run reads them all over the most days.
    weekly_rereads: Mapping[str, int] = field(default_factory=dict[str, int])
    # Shared upstream API budget name (``analytics/api-budget``), when several
    # sources draw from one quota and should take turns in the run queue.
    api_budget: str | None = None
    # When set, one job and optional refresh schedule is built per table
    # instead of one combined job for the whole source (ADR 0081). Each
    # table's own schedule, or None where it takes ``schedule``.
    table_schedules: Mapping[str, Refresh | None] | None = None
    # Setting path for schedule discovery tags, when not ``sources.<source>``,
    # such as ``sources.<source>.tables.<table>`` on a per-table schedule.
    schedule_setting: str | None = None
    # What the windowed rows are, for schedule descriptions, such as
    # "Gorgias ticket updates".
    rows: str | None = None

    def __post_init__(self) -> None:
        if self.days_per_run < 1:
            raise ValueError("days_per_run must be at least 1")

    @property
    def refresh_rerun_days(self) -> int:
        """Days before the current one a scheduled refresh reads again: at
        least a week when it runs weekly, so consecutive ticks overlap."""
        if self.schedule is not None and self.schedule.refresh == "weekly":
            return max(self.rerun_days, WEEKLY_RERUN_DAYS)
        return self.rerun_days


def resolve_plan(source: WindowedSource, plan: Plan) -> Plan:
    """Resolve ``prune_weekly`` against ``source`` and validate table sets."""
    if plan.prune_weekly:
        pruners = frozenset(t.name for t in source.tables if t.prunes is not None)
        plan = replace(plan, weekly=plan.weekly | pruners)
    if plan.weekly - snapshot_keys(source).keys():
        raise ValueError(f"{source.name}: only snapshot tables can be weekly")
    if plan.daily - windowed_keys(source).keys():
        raise ValueError(f"{source.name}: only windowed tables can be daily")
    if plan.weekly_rereads.keys() - windowed_keys(source).keys():
        raise ValueError(f"{source.name}: only windowed tables can be reread weekly")
    return plan


def table_keys(
    source: WindowedSource, tables: Iterable[Table] | None = None
) -> dict[str, dg.AssetKey]:
    """Each table's asset key, for ``tables`` or all of the source's."""
    return {
        table.name: dg.AssetKey(["raw", *source.name.split("."), table.name])
        for table in (source.tables if tables is None else tables)
    }


def snapshot_keys(
    source: WindowedSource, weekly: frozenset[str] | None = None
) -> dict[str, dg.AssetKey]:
    """The snapshot tables' keys: all of them, or those not ``weekly``."""
    return table_keys(
        source,
        (
            t
            for t in source.tables
            if not t.windowed and (weekly is None or t.name not in weekly)
        ),
    )


def windowed_keys(source: WindowedSource) -> dict[str, dg.AssetKey]:
    return table_keys(source, (t for t in source.tables if t.windowed))


def _first_hole(loaded: AbstractSet[str], days: Sequence[str]) -> str | None:
    started = False
    for day in days[:-1]:
        if day in loaded:
            started = True
        elif started:
            return day
    return None


def gap_start(
    instance: dg.DagsterInstance,
    daily: dg.DailyPartitionsDefinition,
    key: dg.AssetKey,
    days: Sequence[str],
) -> str | None:
    """The first of ``days`` before the last (today) that ``key`` still needs
    although an earlier one has loaded: the first it never read, or the day
    before that when its read stopped before the day ended, as the last read
    before a stop does. Coverage stays stopped there until it is read, so
    schedules and plain runs both start there."""
    hole = _first_hole(instance.get_materialized_partitions(key), days)
    if hole is None:
        return None
    before = days[days.index(hole) - 1]
    return hole if complete_days(instance, daily, key, [before]) else before


@dataclass(frozen=True)
class Days:
    """A source's daily partitions, the days each plain run reads again,
    its windowed tables, and the most days one backfill or catch-up run takes."""

    daily: dg.DailyPartitionsDefinition
    rerun_days: int
    windowed: Mapping[str, dg.AssetKey]
    days_per_run: int = DAYS_PER_RUN


class NeedsHistory(Exception):
    """A plain run of days the load should read as a history load."""


def catch_up(
    instance: dg.DagsterInstance,
    days: Days,
    keys: Iterable[dg.AssetKey],
    now: datetime,
) -> tuple[str, str]:
    """The first and last day a plain run reads: from ``rerun_days`` before
    the last day every table in ``keys`` has loaded, or from an earlier day a
    table still needs (``gap_start``), through today. Raises NeedsHistory when a
    table has never loaded a day, or when that span is more than
    ``days_per_run`` days besides the ones read again."""
    keys = tuple(keys)
    found = [instance.get_materialized_partitions(key) for key in keys]
    if not found or not all(found):
        raise NeedsHistory("has never loaded its days")
    last = min(max(partitions) for partitions in found)
    every = days.daily.get_partition_keys(current_time=now)
    missing = sum(1 for day in every if day > last)
    if missing > days.days_per_run:
        raise NeedsHistory(f"is {missing} days behind")
    first = every[max(0, bisect_right(every, last) - 1 - days.rerun_days)]
    hole = min(
        (h for key in keys if (h := gap_start(instance, days.daily, key, every))),
        default=None,
    )
    if hole is not None and hole < first:
        span = sum(1 for day in every if day >= hole)
        if span > days.days_per_run + days.rerun_days + 1:
            raise NeedsHistory(f"has not read all of {hole}, {span} days ago")
        first = hole
    return first, every[-1]
