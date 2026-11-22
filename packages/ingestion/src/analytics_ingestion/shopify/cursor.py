"""A run's dlt cursor, and whether its window holds anything to read."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Protocol

import dlt

from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.pipeline import LAG_SECONDS


class Windowed(Protocol):
    """The parts of a run its cursor is built from."""

    @property
    def mode(self) -> str: ...
    @property
    def field(self) -> str: ...
    @property
    def start(self) -> datetime: ...
    @property
    def end(self) -> datetime: ...


def cursor_of(run: Windowed) -> dlt.sources.incremental[datetime] | None:
    if run.mode == "refresh":
        return dlt.sources.incremental[datetime](
            "updated_at", initial_value=run.start, lag=LAG_SECONDS
        )
    if run.mode == "bounded":
        # An explicit end makes the run stateless: the refresh cursor is untouched.
        return dlt.sources.incremental[datetime](
            run.field,
            initial_value=run.start,
            end_value=run.end,
            on_cursor_value_missing="include",
        )
    return None


def nothing_to_read(mode: str, start: datetime, end: datetime) -> bool:
    """True when the window is empty, as when a run ends before the cursor a
    later run left. A refresh whose cursor is ahead of the clock fails instead:
    it would pass as a healthy run that found no changes, every time, until
    the clock catches up. The cursor gets there when the first refresh was
    seeded from a start in the future."""
    if mode == "refresh" and start > datetime.now(UTC):
        raise ConfigurationError(
            f"This refresh can read nothing: it continues from {start.isoformat()},"
            " which is in the future. Its first run was seeded from a schedule"
            " start in the future. Refreshes read again once that time has"
            " passed; until then, start a lookback over the window to load."
        )
    return start >= end
