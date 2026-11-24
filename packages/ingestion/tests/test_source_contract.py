"""What every source's definitions promise, loaded together as the code location
loads them: every settings file present and every source listed."""

from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config import LANES

from analytics_ingestion.definitions import defs
from tests.source_environment import LANELESS, SOURCES, write_environment

ZONE = "America/Denver"
# The infrastructure diagnostic is no source's load.
DIAGNOSTIC = "scaffold_check"
# Jobs that write nothing: the diagnostic, and the look at a raw dataset.
READ_ONLY = {DIAGNOSTIC, "raw_look"}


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
    assert {n: s.default_status for n, s in schedules.items()} == dict.fromkeys(
        schedules, dg.DefaultScheduleStatus.STOPPED
    )
    assert {n: s.execution_timezone for n, s in schedules.items()} == dict.fromkeys(
        schedules, ZONE
    )
    loads = [job for job in loaded.jobs or [] if job.name not in READ_ONLY]
    assert loads
    assert {
        job.name
        for job in loads
        if "analytics/exclusive-resource" not in (job.tags or {})
    } == set()
    # Every load queues in the work lane, which leaves a place for a check.
    assert {(job.tags or {}).get("analytics/run-lane") for job in loads} == {"work"}


def test_only_sources_with_a_lane_register_a_schedule(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    schedules = [
        s
        for s in load(monkeypatch, tmp_path).schedules or []
        if isinstance(s, dg.ScheduleDefinition)
    ]

    def scheduling(source: str) -> set[str]:
        return {s.name for s in schedules if source in s.name or source in s.job_name}

    assert set(LANELESS) == set(SOURCES) - set(LANES)
    assert {source: scheduling(source) for source in LANELESS} == {
        source: set() for source in LANELESS
    }
    assert {source for source in LANES if not scheduling(source)} == set()


@pytest.mark.parametrize("source", list(SOURCES))
def test_a_source_not_listed_registers_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source: str
) -> None:
    # shopify_inventory_history's names contain shopify_inventory's.
    longer = [other for other in SOURCES if other != source and source in other]

    def own(name: str) -> bool:
        return source in name and not any(other in name for other in longer)

    listed = names(load(monkeypatch, tmp_path))
    unlisted = names(load(monkeypatch, tmp_path, (source,)))

    assert {name for name in listed if own(name)}
    assert {name for name in unlisted if own(name)} == set()
