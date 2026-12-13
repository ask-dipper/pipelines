"""The days a scheduled tick reads besides its usual ones (``kit.partitioned``,
Recovery): a day in the look-back whose read stopped short, and a day never
read after a table's first loaded day, however old (``plan.gap_start``), and
how a tick splits them into runs."""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

import dagster as dg

from analytics_ingestion.kit.incremental import complete_days
from analytics_ingestion.kit.plan import Plan, gap_start
from analytics_ingestion.kit.reads import WEEKLY_RERUN_DAYS


@dataclass(frozen=True)
class TickDays:
    """Daily partitions through a scheduled tick and the plan for reading them."""

    daily: dg.DailyPartitionsDefinition
    keys: Sequence[str]
    plan: Plan

    @property
    def span_days(self) -> int:
        """Even a today-only refresh must find interrupted reads throughout
        the look-back, including the day before the usual reread."""
        return max(
            self.plan.days_per_run, self.plan.refresh_rerun_days + 1, WEEKLY_RERUN_DAYS
        )

    def _first(self, rerun_days: int) -> str:
        return self.keys[max(0, len(self.keys) - 1 - rerun_days)]

    def daily_audit_range(
        self, instance: dg.DagsterInstance, windowed: Iterable[dg.AssetKey]
    ) -> tuple[str, str]:
        """One bounded reread. Older gaps are the refresh's responsibility."""
        first = self._first(self.plan.rerun_days)
        recovery = _lookback_start(instance, self, windowed)
        if recovery is not None:
            first = min(first, recovery)
        before = max(self.plan.days_per_run, self.plan.rerun_days)
        start = self.keys.index(first)
        return first, self.keys[min(len(self.keys) - 1, start + before)]

    def refresh_ranges(
        self,
        instance: dg.DagsterInstance,
        windowed: Iterable[dg.AssetKey],
        *,
        narrow: bool,
    ) -> list[tuple[str, str]]:
        """Read through today, with a separate repair run when needed.
        Prioritize a partial day before it ages out of the look-back, even
        when an older gap has to wait another tick."""
        rerun = 0 if narrow else self.plan.refresh_rerun_days
        first = self._first(rerun)
        before = max(self.plan.days_per_run, rerun)
        windowed = tuple(windowed)
        short = _cut_short(instance, self, windowed, first)
        if short is not None:
            if len(self.keys) - 1 - self.keys.index(short) > before:
                return _spans(self.keys, first, short, before)
            first = short
        repair = _repair_start(instance, self, windowed)
        return _spans(self.keys, first, repair, before)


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


def _lookback_start(
    instance: dg.DagsterInstance, days: TickDays, windowed: Iterable[dg.AssetKey]
) -> str | None:
    """Earliest day before today in the last ``days.span_days`` that any
    started windowed asset still needs; None when none does."""
    window = _recovery_span(days.keys, days.span_days)
    found = [
        day
        for key in windowed
        if (day := _asset_resume_day(instance, days.daily, window, key)) is not None
    ]
    return min(found, default=None)


def _repair_start(
    instance: dg.DagsterInstance, days: TickDays, windowed: Iterable[dg.AssetKey]
) -> str | None:
    """Earliest day before today that any started windowed asset still needs:
    in the last ``days.span_days``, or anywhere after its first loaded day
    (``plan.gap_start``)."""
    windowed = tuple(windowed)
    found = [
        day
        for key in windowed
        if (day := gap_start(instance, days.daily, key, days.keys))
    ]
    recent = _lookback_start(instance, days, windowed)
    return min([*found, recent] if recent else found, default=None)


def _cut_short(
    instance: dg.DagsterInstance,
    days: TickDays,
    windowed: Iterable[dg.AssetKey],
    first: str,
) -> str | None:
    """The earliest day in the look-back before ``first`` that any of
    ``windowed`` read only in part."""
    _, span = _recovery_span(days.keys, days.span_days)
    found: list[str] = []
    for key in windowed:
        materialized = instance.get_materialized_partitions(key)
        read = [day for day in span[:-1] if day < first and day in materialized]
        complete = complete_days(instance, days.daily, key, read)
        found.extend(day for day in read if day not in complete)
    return min(found, default=None)


def _spans(
    keys: Sequence[str], first: str, repair: str | None, before: int
) -> list[tuple[str, str]]:
    """The day ranges one tick reads: ``first`` through today, and from
    ``repair`` when that earlier day still needs reading. One range when it
    spans at most ``before`` days besides its first. Otherwise a range of that
    many from ``repair``, ending before ``first``, and then the usual one: a
    gap fills oldest first while every tick still reads today."""
    today = len(keys) - 1
    if repair is None or repair >= first:
        return [(first, keys[today])]
    start = keys.index(repair)
    if today - start <= before:
        return [(repair, keys[today])]
    end = min(start + before, keys.index(first) - 1)
    return [(repair, keys[end]), (first, keys[today])]


def _recovery_span(
    keys: Sequence[str], span_days: int
) -> tuple[str | None, Sequence[str]]:
    window_start = max(0, len(keys) - 1 - span_days)
    preceding = keys[window_start - 1] if window_start > 0 else None
    return preceding, keys[window_start:]
