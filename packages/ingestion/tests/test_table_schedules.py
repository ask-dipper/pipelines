"""The refresh schedule of a job that loads one table of a connection."""

from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest

from tests.dagster_runs import tick
from tests.test_google_sheets import JOB, LISTED, PRICES_JOB, definitions


def test_a_tabs_tick_starts_its_job_and_skips_while_that_job_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    body = LISTED.replace("    d:\n", "      schedule: {refresh: hourly}\n    d:\n")
    defs = definitions(monkeypatch, tmp_path, body)
    schedule = defs.resolve_schedule_def("google_sheets_c_prices_refresh_schedule")
    assert isinstance(schedule, dg.ScheduleDefinition)
    at = datetime(2026, 2, 1, tzinfo=UTC)

    [request] = tick(schedule, at).requests
    assert request.run_key == f"{PRICES_JOB}:{at.isoformat()}"
    assert request.tags["dagster/priority"] == "10"
    # Another tab's run does not hold this one back.
    assert tick(schedule, at, running=JOB).requests
    busy = tick(schedule, at, running=PRICES_JOB)
    assert not busy.requests
    assert busy.skip_message == f"A {PRICES_JOB} run is queued, running or canceling"
