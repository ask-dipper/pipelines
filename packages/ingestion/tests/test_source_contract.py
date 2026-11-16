"""What every source's definitions promise, loaded together as the code location
loads them: every settings file present and every source listed."""

from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.definitions import defs
from tests.source_environment import SOURCES, write_environment

ZONE = "America/Denver"
# The infrastructure diagnostic is no source's load.
DIAGNOSTIC = "scaffold_check"


def load(
    monkeypatch: pytest.MonkeyPatch, root: Path, unlisted: tuple[str, ...] = ()
) -> dg.Definitions:
    env = write_environment(monkeypatch, root, zone=ZONE, unlisted=unlisted)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return defs()


def names(loaded: dg.Definitions) -> set[str]:
    """Every job, schedule, sensor and asset the definitions register."""
    registered = {job.name for job in loaded.jobs or []}
    registered |= {schedule.name for schedule in loaded.schedules or []}
    registered |= {sensor.name for sensor in loaded.sensors or []}
    for asset in loaded.assets or []:
        if isinstance(asset, dg.AssetsDefinition):
            registered |= {"/".join(key.path) for key in asset.keys}
    return registered


def test_schedules_are_stopped_in_the_reporting_zone_and_loads_are_exclusive(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = load(monkeypatch, tmp_path)

    registered = list(loaded.schedules or [])
    schedules = {s.name: s for s in registered if isinstance(s, dg.ScheduleDefinition)}
    assert len(schedules) == len(registered) > 0
    assert {n: s.default_status for n, s in schedules.items()} == {
        n: dg.DefaultScheduleStatus.STOPPED for n in schedules
    }
    assert {n: s.execution_timezone for n, s in schedules.items()} == {
        n: ZONE for n in schedules
    }
    loads = [job for job in loaded.jobs or [] if job.name != DIAGNOSTIC]
    assert loads
    assert {
        job.name
        for job in loads
        if "analytics/exclusive-resource" not in (job.tags or {})
    } == set()


@pytest.mark.parametrize("source", list(SOURCES))
def test_a_source_not_listed_registers_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source: str
) -> None:
    listed = names(load(monkeypatch, tmp_path))
    unlisted = names(load(monkeypatch, tmp_path, (source,)))

    assert {name for name in listed if source in name}
    assert {name for name in unlisted if source in name} == set()
