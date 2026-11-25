"""The orchestrator-agnostic interface of a source (ADR 0058).

A source is a ``WindowedSource``: a manifest of the tables it can load and
one entry point, ``load(source, env, start, end, tables)``. Nothing here
knows about Dagster or any other scheduler; whoever calls ``load`` decides
which tables, which window and when.

* **Manifest.** Each ``Table`` names its primary key and either the field
  its rows are filtered on (a *windowed* table, merged on its key) or none
  (a *snapshot* table, replaced in full on every load). ``parent`` names
  the table a child is read through: dlt reads the parent when only the
  child is asked for, without storing it.
* **Load.** ``read(env, start, end)`` returns a dlt source with one
  resource per table; windowed resources read only rows whose field falls
  in ``[start, end)``, snapshot resources ignore the window. ``load`` keeps
  the tables asked for (``with_resources``) and writes them through
  ``kit.writes``. There is no cursor, lookback or catch-up: reading a window
  twice is harmless.

``env`` selects the destination and settings files, as for every source
(``kit.runtime``).
"""

from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import datetime

from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.writes import open_writes, row_counts

Metadata = dict[str, str | int | list[str]]


@dataclass(frozen=True)
class Table:
    """One table a source can load. ``window_field`` None makes it a snapshot."""

    name: str
    primary_key: tuple[str, ...]
    window_field: str | None
    description: str
    parent: str | None = None

    @property
    def windowed(self) -> bool:
        return self.window_field is not None


@dataclass(frozen=True)
class WindowedSource:
    """A source's manifest and the two functions behind ``load``: ``pipeline``
    opens the dlt pipeline it writes, ``read`` returns its resources for one
    window, both bounds UTC. ``name`` is as client.yaml lists the source:
    ``<source>.<connection>`` for one of several connections, such as
    ``bigquery.goodday``."""

    name: str
    tables: tuple[Table, ...]
    pipeline: Callable[[Mapping[str, str]], Pipeline]
    read: Callable[[Mapping[str, str], datetime, datetime], DltSource]

    def table(self, name: str) -> Table:
        for table in self.tables:
            if table.name == name:
                return table
        raise ValueError(f"{self.name} declares no table {name!r}")


def load(
    source: WindowedSource,
    env: Mapping[str, str],
    window: tuple[datetime, datetime],
    tables: Collection[str] | None = None,
) -> Metadata:
    """Load ``tables`` (all by default) for ``window``, ``[start, end)``;
    the load's metadata: the window, rows per table and dlt load ids."""
    start, end = window
    if start >= end:
        raise ValueError(f"Window {start.isoformat()} .. {end.isoformat()} is empty")
    names = [table.name for table in source.tables] if tables is None else tables
    chosen = [source.table(name).name for name in names]
    writes = open_writes(source.pipeline(env))
    info = writes.run(source.read(env, start, end).with_resources(*chosen))
    counts = {
        table: rows
        for table, rows in row_counts(writes.pipeline).items()
        if table in chosen
    }
    return {
        "window_start": start.isoformat(),
        "window_end": end.isoformat(),
        **{f"{table}_rows": counts.get(table, 0) for table in sorted(chosen)},
        "load_ids": list(info.loads_ids),
    }
