"""Which scheduled run reads each of a source's tables (ADR 0089).

A declaration says it in ``reads``, plain data with no orchestrator in it;
the reference Dagster consumer resolves the rules against the source's
manifest (``table_slots``) and builds its schedules from the ``Slots``.
"""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Literal

from analytics_ingestion.kit.windowed import Table, WindowedSource

# A weekly run happens every seven days, so it reads at least the last seven
# days before the current one to overlap the previous one.
WEEKLY_RERUN_DAYS = 7

# The scheduled runs of a source, fastest first: its refresh, the daily audit
# beside a refresh faster than daily, and the Sunday weekly audit (ADR 0077).
Slot = Literal["refresh", "daily", "weekly"]


@dataclass(frozen=True)
class Reads:
    """One rule of a declaration's ``reads`` (ADR 0089): the fastest
    scheduled run that reads ``tables``, which are named or, for a manifest
    known only once the loader returns it, chosen by a test of each
    ``Table``, such as ``prunes``. A table no rule names is read by the
    refresh. ``weekly_days`` has the weekly audit read a windowed table over
    that many days before the current one: again, for one a faster run reads
    too, or for the only time, for one whose ``fastest`` is ``weekly``."""

    tables: frozenset[str] | Callable[[Table], bool]
    fastest: Slot = "refresh"
    weekly_days: int | None = None

    @property
    def names(self) -> frozenset[str]:
        """The tables the rule names; none when it tests each table."""
        return frozenset() if callable(self.tables) else self.tables

    def covers(self, table: Table) -> bool:
        if callable(self.tables):
            return self.tables(table)
        return table.name in self.tables


def prunes(table: Table) -> bool:
    """Whether ``table`` is a snapshot that lists a windowed table's keys."""
    return table.prunes is not None


@dataclass(frozen=True)
class Slots:
    """A declaration's ``reads`` for one source's manifest (``table_slots``):
    the tables a refresh faster than daily leaves to the daily audit, the
    tables every faster run leaves to the weekly audit, and the windowed
    tables the weekly audit reads, each over that many days before the
    current one. A table in none of them is read by the refresh."""

    daily: frozenset[str] = frozenset()
    weekly: frozenset[str] = frozenset()
    weekly_days: Mapping[str, int] = field(default_factory=dict[str, int])

    def only(self, tables: frozenset[str]) -> "Slots":
        """These slots for a job of some of the source's tables."""
        return Slots(
            self.daily & tables,
            self.weekly & tables,
            {name: n for name, n in self.weekly_days.items() if name in tables},
        )


def table_slots(source: WindowedSource, reads: Sequence[Reads]) -> Slots:
    """``reads`` resolved against ``source``'s manifest. A windowed table
    left to the weekly audit without ``weekly_days`` is read over a week."""
    named = frozenset[str]().union(*(rule.names for rule in reads))
    if missing := named - {table.name for table in source.tables}:
        raise ValueError(f"{source.name}: reads names no table {sorted(missing)}")
    daily: set[str] = set()
    weekly: set[str] = set()
    weekly_days: dict[str, int] = {}
    for table in source.tables:
        rules = [rule for rule in reads if rule.covers(table)]
        if len(rules) > 1:
            raise ValueError(f"{source.name}: two rules of reads cover {table.name}")
        if not rules:
            continue
        rule = rules[0]
        if rule.fastest == "daily":
            daily.add(table.name)
        if rule.fastest == "weekly":
            weekly.add(table.name)
        if rule.weekly_days is not None:
            weekly_days[table.name] = rule.weekly_days
        elif rule.fastest == "weekly" and table.windowed:
            weekly_days[table.name] = WEEKLY_RERUN_DAYS
    return Slots(frozenset(daily), frozenset(weekly), weekly_days)


def check_slots(source: WindowedSource, slots: Slots) -> None:
    """Refuses slots ``source``'s manifest cannot take."""
    tables = {table.name for table in source.tables}
    windowed = {table.name for table in source.tables if table.windowed}
    if slots.weekly - tables:
        raise ValueError(f"{source.name}: the weekly audit reads a table not in it")
    if slots.daily - windowed:
        raise ValueError(
            f"{source.name}: only a windowed table can wait for the daily audit"
        )
    if slots.weekly_days.keys() - windowed:
        raise ValueError(f"{source.name}: only windowed tables are read over days")
    if (slots.weekly & windowed) - slots.weekly_days.keys():
        raise ValueError(
            f"{source.name}: a windowed table the weekly audit reads needs its days"
        )
    if windowed and not windowed - slots.daily - slots.weekly:
        raise ValueError(
            f"{source.name}: the refresh must read at least one windowed table"
        )
