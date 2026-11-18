"""Contiguous half-open windows that cover one snapshot's history."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from analytics_ingestion.kit.window import split


@dataclass(frozen=True)
class Window:
    start: datetime
    end: datetime


def windows(start: datetime, end: datetime, *, hours: int) -> list[Window]:
    """Split ``[start, end)`` into ``hours``-long windows; the last one is clipped."""
    pieces = split(start, end, timedelta(hours=hours))
    return [Window(lower, upper) for lower, upper in pieces]
