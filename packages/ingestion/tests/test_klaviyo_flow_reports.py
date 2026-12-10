"""Klaviyo's flow series report, a source of its own, against an offline fake."""

from datetime import timedelta
from pathlib import Path
from typing import cast

import pytest

from analytics_ingestion.kit.windowed import load
from analytics_ingestion.klaviyo.source import KLAVIYO, KLAVIYO_FLOW_REPORTS
from analytics_ingestion.registry import default_registry
from tests.duckdb_reads import source_rows
from tests.klaviyo_fakes import START, WINDOW, environment, fake


def test_flow_figures_cover_the_account_days_the_window_touches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = fake(monkeypatch)

    _ = load(KLAVIYO_FLOW_REPORTS, environment(tmp_path), WINDOW)

    # 07:00 UTC is midnight in Denver, so the window is one account day.
    [attributes] = klaviyo.posted()
    assert attributes["timeframe"] == {
        "start": "2026-11-10T00:00:00",
        "end": "2026-11-10T23:59:59",
    }
    assert attributes["interval"] == "daily"
    assert attributes["conversion_metric_id"] == "PO1"
    assert "flow_message_name" in cast(list[str], attributes["group_by"])
    assert source_rows(
        tmp_path,
        "klaviyo_flow_reports",
        "select flow_message_name, day::varchar, recipients, conversions "
        "from raw_klaviyo_flow_reports.flow_daily order by day",
    ) == [
        ("Welcome email", "2026-11-10", 10.0, 1.0),
        ("Welcome email", "2026-11-11", 20.0, 0.0),
    ]


def test_the_flow_report_is_not_a_table_of_the_events_source() -> None:
    assert [table.name for table in KLAVIYO_FLOW_REPORTS.tables] == ["flow_daily"]
    assert "flow_daily" not in {table.name for table in KLAVIYO.tables}


def test_a_window_past_klaviyos_sixty_days_is_asked_for_in_parts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = fake(monkeypatch)
    window = (START - timedelta(days=130), START)

    _ = load(KLAVIYO_FLOW_REPORTS, environment(tmp_path), window)

    # Klaviyo refuses a daily series longer than 60 days.
    assert [posted["timeframe"] for posted in klaviyo.posted()] == [
        {"start": "2026-07-03T00:00:00", "end": "2026-08-31T23:59:59"},
        {"start": "2026-09-01T00:00:00", "end": "2026-10-30T23:59:59"},
        {"start": "2026-10-31T00:00:00", "end": "2026-11-09T23:59:59"},
    ]


def test_a_year_of_history_asks_for_the_flow_report_thirteen_times(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Klaviyo allows 225 flow report requests a day. A history load runs
    ``days_per_run`` days per run, and each run asks once."""
    klaviyo = fake(monkeypatch)
    env = environment(tmp_path)
    per_run = default_registry().declarations["klaviyo_flow_reports"].days_per_run

    for first in range(0, 365, per_run):
        days = min(per_run, 365 - first)
        start = START - timedelta(days=365 - first)
        _ = load(KLAVIYO_FLOW_REPORTS, env, (start, start + timedelta(days=days)))

    assert per_run == 30
    assert len(klaviyo.posted()) == 13
