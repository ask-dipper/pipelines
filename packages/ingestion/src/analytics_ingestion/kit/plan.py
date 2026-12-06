"""How the reference Dagster consumer runs one source (``kit.partitioned``):
its ``Plan``, and the asset key of each of the source's tables."""

from bisect import bisect_right
from collections.abc import Iterable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

import dagster as dg
from analytics_client_config import Refresh

from analytics_ingestion.kit.dagster import DEFAULT_MAX_RUNTIME, Load
from analytics_ingestion.kit.windowed import Table, WindowedSource

# Default days a backfill or plain catch-up run reads as one window: fewer
# runs to start than one a day, few enough days to fit a load's max runtime.
DAYS_PER_RUN = 7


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
    # Snapshot tables the refresh leaves to a weekly run of their own.
    weekly: frozenset[str] = frozenset()
    # Windowed tables the weekly run reads again, each over this many days
    # before the current one; one run reads them all over the most days.
    weekly_rereads: Mapping[str, int] = field(default_factory=dict[str, int])
    # Shared upstream API budget name (``analytics/api-budget``), when several
    # sources draw from one quota and should take turns in the run queue.
    api_budget: str | None = None
    # When set, one job and optional refresh schedule is built per table
    # (keyed by table name) instead of one combined job for the whole source.
    table_schedules: Mapping[str, Refresh | None] | None = None
    # What the windowed rows are, for schedule descriptions, such as
    # "Gorgias ticket updates".
    rows: str | None = None

    def __post_init__(self) -> None:
        if self.days_per_run < 1:
            raise ValueError("days_per_run must be at least 1")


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


def first_gap(loaded: AbstractSet[str], days: Sequence[str]) -> str | None:
    """The first of ``days`` before the last (today) that has not loaded
    although an earlier one of ``days`` has: a hole that leaves coverage
    stopped until it is read. Schedules and plain runs both start there."""
    started = False
    for day in days[:-1]:
        if day in loaded:
            started = True
        elif started:
            return day
    return None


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
    table skipped (``first_gap``), through today. Raises NeedsHistory when a
    table has never loaded a day, or when that span is more than
    ``days_per_run`` days besides the ones read again."""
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
        (hole for loaded in found if (hole := first_gap(loaded, every))), default=None
    )
    if hole is not None and hole < first:
        span = sum(1 for day in every if day >= hole)
        if span > days.days_per_run + days.rerun_days + 1:
            raise NeedsHistory(f"has not loaded {hole}, {span} days ago")
        first = hole
    return first, every[-1]
