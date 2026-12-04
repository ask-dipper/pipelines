"""A windowed table whose late data outlasts the refresh's rereads is read
again far back by the weekly run, while the refresh reads it as usual."""

from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config import Refresh

from analytics_ingestion.kit.partitioned_schedules import RANGE_END, RANGE_START
from analytics_ingestion.kit.windowed import Table
from tests.source_environment import write_settings
from tests.test_partitioned import (
    OTHERS,
    SNAPSHOT,
    TABLES,
    Recorder,
    definitions,
    ticked,
)


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for name, value in write_settings(tmp_path).items():
        monkeypatch.setenv(name, value)


def recorder(tables: tuple[Table, ...], rereads: Mapping[str, int]) -> Recorder:
    found = Recorder(tables)
    found.weekly_rereads = rereads
    return found


@pytest.mark.usefixtures("env")
def test_a_weekly_reread_reads_a_windowed_table_far_back_on_sunday(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(
        monkeypatch,
        tmp_path,
        recorder(TABLES, {"others": 5}),
        Refresh("daily"),
    )
    schedules = {
        s.name: s for s in defs.schedules or [] if isinstance(s, dg.ScheduleDefinition)
    }
    assert set(schedules) == {"fake_refresh_schedule", "fake_weekly_audit_schedule"}
    at = datetime(2026, 7, 10, 15, tzinfo=UTC)

    # The refresh still reads every table over its usual days.
    refresh = ticked(schedules["fake_refresh_schedule"], at)
    assert refresh.asset_selection is None
    assert refresh.tags[RANGE_START] == "2026-07-09"

    weekly = ticked(schedules["fake_weekly_audit_schedule"], at)
    assert weekly.asset_selection == [OTHERS]
    assert (weekly.tags[RANGE_START], weekly.tags[RANGE_END]) == (
        "2026-07-05",
        "2026-07-10",
    )
    assert weekly.tags["dagster/max_runtime"] == str(24 * 60 * 60)
    with pytest.raises(ValueError, match="only windowed tables"):
        _ = definitions(
            monkeypatch,
            tmp_path,
            recorder((*TABLES, SNAPSHOT), {"lists": 5}),
        )
