"""A run of a daily report source reads recent days, or exactly the days it
is asked for. A request never moves where recent runs got to, and never
claims the source is covered."""

from datetime import date
from pathlib import Path
from typing import cast

import pytest

from analytics_ingestion.ga4.source import load_ga4
from analytics_ingestion.kit.window import DayRequest
from tests import test_ga4 as ga4
from tests.duckdb_reads import coverage

SEPTEMBER = DayRequest(date(2026, 9, 1), date(2026, 9, 30))


def ga4_days(api: ga4.Ga4) -> list[str]:
    """The distinct days the run asked GA4 for, oldest first."""
    ranges = [cast(list[dict[str, str]], body["dateRanges"])[0] for body in api.bodies]
    return sorted({found["startDate"] for found in ranges} - {"yesterday"})


def test_ga4_reads_the_days_asked_for_and_keeps_its_place(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = ga4.environment(tmp_path, monkeypatch)
    raw = tmp_path / "state/ga4/local/ga4.duckdb"
    _ = load_ga4(env, api=ga4.Ga4(), now=ga4.NOW)
    covered = coverage(raw)

    asked = ga4.Ga4()
    week = DayRequest(date(2026, 9, 1), date(2026, 9, 7))
    report = load_ga4(env, week, api=asked, now=ga4.NOW)

    assert ga4_days(asked) == ga4.iso(date(2026, 9, 1), date(2026, 9, 7))
    assert (report["window_start"], report["window_end"]) == (
        "2026-09-01",
        "2026-09-07",
    )
    assert coverage(raw) == covered
    # The next recent run rereads from where the first one got to, and still
    # never before the history start the request reached behind.
    recent = ga4.Ga4()
    _ = load_ga4(env, api=recent, now=ga4.NOW)
    assert ga4_days(recent) == ga4.iso(date(2026, 11, 1), ga4.YESTERDAY)
