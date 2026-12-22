"""The orchestrator-agnostic interface of a source (ADR 0058).

A source is a ``WindowedSource``: a manifest of the tables it can load and
one entry point, ``load(source, env, (start, end), tables)``. Nothing here
knows about Dagster or any other scheduler; whoever calls ``load`` decides
which tables, which window and when.

* **Manifest.** A *windowed* table names the field that filters its rows.
  A *snapshot* table has no such field and is read in full. Either can
  have a primary key. The resource decides which rows a reread replaces.
  ``parent`` names the table a child is read through. When asked for the
  child alone, dlt reads the parent without storing it. A pruning snapshot
  lists all current keys of the windowed table it ``prunes`` (``kit.prune``).
* **Load.** ``read(env, start, end)`` returns a dlt source with one
  resource per table. A windowed resource reads ``[start, end)`` at the
  precision its API supports. A snapshot can use the window end to date
  a copy without filtering the rows it reads. ``load`` keeps
  the tables asked for (``with_resources``), describes each as its
  ``Table`` does, and writes them through ``kit.writes``. A table's declared
  ``nested`` tables, which dlt creates only once a row needs them, are
  created empty if no row has, so a reader finds them. There is no cursor,
  lookback or catch-up: reading a window twice is harmless.

``env`` selects the destination and settings files, as for every source
(``kit.runtime``).
"""

from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from analytics_client_config import (
    CONFIG_VARIABLE,
    DEFAULT_PATH,
    raw_dataset_name,
    raw_target_name,
    renames_for_source,
)
from analytics_client_config import load as load_config
from dlt.common.schema.utils import normalize_table_identifiers
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.migrated_schema import restore_migrated_schema
from analytics_ingestion.kit.migrations import require_migrated
from analytics_ingestion.kit.progress import attempt
from analytics_ingestion.kit.prune import prune
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.tables import ensure_nested_tables
from analytics_ingestion.kit.writes import open_writes, row_counts

Metadata = dict[str, str | int | list[str]]
# A nested table's name to its ``(column, dlt type)`` pairs.
Nested = Mapping[str, Sequence[tuple[str, str]]]


@dataclass(frozen=True)
class Table:
    """One table a source can load. ``window_field`` None makes it a snapshot."""

    name: str
    primary_key: tuple[str, ...]
    window_field: str | None
    description: str
    parent: str | None = None
    # Tables dlt nests under this one, such as ``products__variants``.
    nested: Nested = field(default_factory=dict[str, Sequence[tuple[str, str]]])
    # The windowed table whose every key this snapshot lists.
    prunes: str | None = None
    # Refuse complete deletion independently for each value of this key.
    prune_scope: str | None = None

    def __post_init__(self) -> None:
        if self.prunes is not None and self.windowed:
            raise ValueError(f"{self.name}: only a snapshot can prune {self.prunes}")

    @property
    def windowed(self) -> bool:
        return self.window_field is not None


@dataclass(frozen=True)
class WindowRead:
    """A ``DltSource`` together with the furthest UTC instant the read holds
    in full (ADR 0041), or ``None`` when no whole day in the window has ended."""

    source: DltSource
    coverage_end: datetime | None


@dataclass(frozen=True)
class WindowedSource:
    """A source's manifest and the function behind ``load``: ``read`` returns
    its resources for one window, both bounds UTC. ``name`` is as client.yaml
    lists the source: ``<source>.<connection>`` for one of several
    connections, such as ``bigquery.goodday``."""

    name: str
    tables: tuple[Table, ...]
    read: Callable[[Mapping[str, str], datetime, datetime], DltSource | WindowRead]

    def __post_init__(self) -> None:
        names: set[str] = set()
        for table in self.tables:
            if table.name in names:
                raise ValueError(f"{self.name}: duplicate table {table.name}")
            names.add(table.name)
            if table.prunes is None:
                continue
            target = self.table(table.prunes)
            pair = f"{self.name}: {table.name} prunes {target.name}"
            if not target.windowed:
                raise ValueError(f"{pair}, which is not windowed")
            keys = set(target.primary_key)
            if not keys or keys != set(table.primary_key):
                raise ValueError(f"{pair} but does not list its primary key")

    def table(self, name: str) -> Table:
        for table in self.tables:
            if table.name == name:
                return table
        raise ValueError(f"{self.name} declares no table {name!r}")


def pipeline(source: str, env: Mapping[str, str]) -> Pipeline:
    """The dlt pipeline source ``source`` writes: named for its target, in
    the target's state folder, loading ``raw_<source>``. A source keeps no
    dlt state of its own, so nothing else names it."""
    name = raw_target_name(source)
    return target(env, name).pipeline(name, raw_dataset_name(source))


def _declare(read: DltSource, name: str) -> None:
    """Put resource ``name``'s declared table and nested tables in the
    schema the load starts from. dlt checks the schema contract against
    that schema, so a column a release newly declares then loads into a
    table whose columns are frozen, while an undeclared one still fails."""
    resource = read.resources[name]
    schema = read.schema
    table = normalize_table_identifiers(resource.compute_table_schema(), schema.naming)
    _ = schema.update_table(table)
    root = table.get("name") or name
    for nested in resource.compute_nested_table_schemas(root, schema.naming):
        _ = schema.update_table(normalize_table_identifiers(nested, schema.naming))


def utc_text(moment: datetime, offset: str = "Z") -> str:
    """``moment`` as most APIs take a window bound: UTC ISO 8601 in whole
    seconds, ending in ``offset``, ``Z`` or ``+00:00``."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S") + offset


def capture_day(zone: ZoneInfo) -> date:
    """Live snapshots show current values even during a historical read."""
    return datetime.now(zone).date()


def local_days(start: datetime, end: datetime, time_zone: str) -> tuple[date, date]:
    """The first and last calendar day ``[start, end)`` touches in
    ``time_zone``, for a source whose API reads whole days."""
    zone = ZoneInfo(time_zone)
    last = end - timedelta(microseconds=1)
    return start.astimezone(zone).date(), last.astimezone(zone).date()


def complete_day_end(
    first: date, last: date, time_zone: str, bound: datetime
) -> datetime | None:
    """UTC end of the latest day of ``time_zone`` in ``[first, last]`` that
    finished on or before ``bound``, or None when none has finished."""
    zone = ZoneInfo(time_zone)
    day = min(last, bound.astimezone(zone).date())
    while day >= first:
        day_end = datetime.combine(day + timedelta(days=1), time(), zone)
        if day_end <= bound:
            return day_end.astimezone(UTC)
        day -= timedelta(days=1)
    return None


def read_days(
    read: Callable[[tuple[date, date]], DltSource],
    start: datetime,
    end: datetime,
    time_zone: str,
) -> WindowRead:
    """``read`` of the days of ``time_zone``, the API's calendar, that
    ``[start, end)`` touches. A day-grain API answers a day that has not
    ended with partial numbers, so coverage reaches only the end of the last
    of those days that has finished, wherever the reporting zone is."""
    days = local_days(start, end, time_zone)
    ceiling = complete_day_end(*days, time_zone, min(end, datetime.now(UTC)))
    return WindowRead(read(days), ceiling)


def day_source(
    name: str,
    tables: tuple[Table, ...],
    read: Callable[[Mapping[str, str], tuple[date, date]], DltSource],
    time_zone: str,
) -> WindowedSource:
    """Adapt a reader of inclusive calendar days to the UTC window interface."""

    def window(env: Mapping[str, str], start: datetime, end: datetime) -> WindowRead:
        return read_days(lambda days: read(env, days), start, end, time_zone)

    return WindowedSource(name, tables, window)


def _coverage_metadata(opened: DltSource | WindowRead, end: datetime) -> Metadata:
    if not isinstance(opened, WindowRead):
        return {}
    if opened.coverage_end is None:
        return {"coverage_end": ""}
    return {"coverage_end": min(opened.coverage_end, end).isoformat()}


def coverage_end(metadata: Metadata, default: datetime) -> datetime | None:
    """The load's coverage ceiling from ``metadata``, ``None`` when no whole
    day completed, or ``default`` when the source sets no separate ceiling."""
    if "coverage_end" not in metadata:
        return default
    raw = str(metadata["coverage_end"])
    return None if not raw else min(default, datetime.fromisoformat(raw))


def read_facts(metadata: Metadata) -> Metadata:
    """Common per-run metadata fields copied onto Dagster materializations."""
    facts: Metadata = {
        "window_start": metadata["window_start"],
        "window_end": metadata["window_end"],
        "load_ids": metadata["load_ids"],
    }
    if "coverage_end" in metadata:
        facts["coverage_end"] = metadata["coverage_end"]
    return facts


def _utc_window(
    source: str, window: tuple[datetime, datetime]
) -> tuple[datetime, datetime]:
    """Compare instants, even when a clock change repeats a local hour."""
    start, end = window
    if start.utcoffset() is None or end.utcoffset() is None:
        raise ValueError(f"{source}: window bounds must be timezone-aware")
    start, end = start.astimezone(UTC), end.astimezone(UTC)
    if start >= end:
        raise ValueError(f"Window {start.isoformat()} .. {end.isoformat()} is empty")
    return start, end


def load(
    source: WindowedSource,
    env: Mapping[str, str],
    window: tuple[datetime, datetime],
    tables: Collection[str] | None = None,
) -> Metadata:
    """Load ``tables`` (all by default) for ``window``, ``[start, end)``;
    the load's metadata: the window, rows per table and dlt load ids."""
    with attempt(source.name) as timing:
        start, end = _utc_window(source.name, window)
        names = [table.name for table in source.tables] if tables is None else tables
        chosen = [source.table(name).name for name in names]
        config = (
            load_config(env)
            if env.get(CONFIG_VARIABLE, "").strip() or DEFAULT_PATH.is_file()
            else None
        )
        opened = pipeline(source.name, env)
        renames = renames_for_source(source.name, config)
        require_migrated(opened, source.name, renames, env)
        timing.opening(pending=opened.has_pending_data)
        writes = open_writes(opened)
        timing.recovered()
        began = datetime.now(UTC)
        window_read = source.read(env, start, end)
        dlt_source = (
            window_read.source if isinstance(window_read, WindowRead) else window_read
        )
        if not opened.default_schema_name or any(
            (parent := source.table(name).prunes)
            and parent not in opened.default_schema.tables
            for name in chosen
        ):
            restore_migrated_schema(opened, renames, dlt_source.schema.name)
        read = dlt_source.with_resources(*chosen)
        for name in chosen:
            _ = read.resources[name].apply_hints(
                additional_table_hints={"description": source.table(name).description}
            )
            _declare(read, name)
        timing.writing(opened.collector)
        info = writes.run(read)
        timing.stage = "finalize"
        nested = {
            name: columns
            for table in chosen
            for name, columns in source.table(table).nested.items()
        }
        if nested:
            ensure_nested_tables(writes.pipeline, nested)
        for snapshot in chosen:
            if (pruned := source.table(snapshot).prunes) is not None:
                prune(writes.pipeline, source.table(pruned), snapshot, began)
        counts = {
            table: rows
            for table, rows in row_counts(writes.pipeline).items()
            if table in chosen
        }
        return {
            "window_start": start.isoformat(),
            "window_end": end.isoformat(),
            **_coverage_metadata(window_read, end),
            **{f"{table}_rows": counts.get(table, 0) for table in sorted(chosen)},
            "load_ids": list(info.loads_ids),
        }
