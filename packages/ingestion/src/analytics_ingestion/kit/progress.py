"""Progress of a load while it runs, written to the run's log.

dlt reports what each step has done so far: rows per table as it extracts
and normalizes, and files and jobs done out of how many. Without a collector
nothing reaches Dagster between a step's start and its end, so a long load
reads as silent. This one writes a line every ``PERIOD`` seconds, and one when
a step that read rows ends, so a person or a tool reading the run's log sees
how far it has come. It logs counts and table names, never a row.

Lines go to the standard ``analytics_ingestion.progress`` logger, so a source
needs no orchestrator: Dagster joins them to the run's log because each
instance file, ``deploy/dagster/instances/*/dagster.yaml``, manages the
``analytics_ingestion`` loggers.
"""

import logging
import time
from collections.abc import Callable
from typing import override

from dlt.common.runtime.collector_base import Collector

# Seconds between lines while a step runs.
PERIOD = 30.0
# dlt's counters that count work done out of a total, and what each counts.
PARTS = {"Resources": "resources", "Files": "files", "Jobs": "jobs"}
# How many tables one line names; the rest are summed.
NAMED_TABLES = 6


LOG = logging.getLogger("analytics_ingestion.progress")


def _emit(line: str) -> None:
    LOG.info(line)


def _elapsed(seconds: float) -> str:
    minutes, rest = divmod(int(seconds), 60)
    return f"{minutes}m {rest}s" if minutes else f"{rest}s"


class ProgressLog(Collector):
    """Writes a step's progress as one line at a time."""

    def __init__(
        self,
        emit: Callable[[str], None] = _emit,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._emit = emit
        self._clock = clock
        self._rows: dict[str, int] = {}
        self._done: dict[str, int] = {}
        self._totals: dict[str, int] = {}
        self._started = 0.0
        self._last = 0.0
        self._lines = 0

    @override
    def _start(self, step: str) -> None:
        self.step = step
        self._rows, self._done, self._totals = {}, {}, {}
        self._started = self._last = self._clock()
        self._lines = 0

    @override
    def update(  # dlt's Collector fixes these parameters.
        self,
        name: str,
        inc: int = 1,
        total: int | None = None,
        inc_total: int | None = None,
        message: str | None = None,
        label: str | None = None,
    ) -> None:
        if label:
            return  # sub-counters such as failed jobs; the run's error names those
        if name in PARTS:
            self._done[name] = self._done.get(name, 0) + inc
            if total is not None:
                self._totals[name] = total
            if inc_total is not None:
                self._totals[name] = self._totals.get(name, 0) + inc_total
        elif not name.startswith("_dlt"):
            self._rows[name] = self._rows.get(name, 0) + inc
        if self._clock() - self._last >= PERIOD:
            self._write("so far")

    @override
    def _stop(self) -> None:
        # A short step with no rows, such as a load of one small file, says
        # nothing: its start and end are in the run's log already.
        if self._lines or (self._rows and self.step.startswith("Extract")):
            self._write("in all")

    def _write(self, when: str) -> None:
        self._last = self._clock()
        self._lines += 1
        parts: list[str] = []
        if self._rows:
            parts.append(f"{sum(self._rows.values()):,} rows {when} ({self._tables()})")
        for name, noun in PARTS.items():
            if name in self._done:
                of = f" of {self._totals[name]:,}" if name in self._totals else ""
                parts.append(f"{self._done[name]:,}{of} {noun} done")
        parts.append(f"{_elapsed(self._last - self._started)} in")
        self._emit(f"{self.step.split(' in ')[0]}: {', '.join(parts)}.")

    def _tables(self) -> str:
        largest = sorted(self._rows.items(), key=lambda item: (-item[1], item[0]))
        named = [f"{table} {rows:,}" for table, rows in largest[:NAMED_TABLES]]
        if len(largest) > NAMED_TABLES:
            named.append(f"{len(largest) - NAMED_TABLES} more tables")
        return ", ".join(named)
