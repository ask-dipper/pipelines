"""Gorgias in the reference Dagster consumer: one asset per table."""

from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import for_source
from tests.client_files import client, listing
from tests.conftest import ThrottledAdapter
from tests.gorgias_fakes import FakeGorgias, environment, rows

JOB_NAME = "gorgias_load"
build_definitions = for_source("gorgias")

LISTED = """\
sources:
  gorgias:
    history_start: 2026-01-01
"""
SCHEDULED = LISTED + "    schedule: {refresh: daily}\n"
DATED = ("tickets", "messages", "customers", "events", "satisfaction_surveys")
SNAPSHOTS = ("users", "teams", "tags")


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str = LISTED
) -> dg.Definitions:
    """Gorgias's definitions, with the process environment a run reads."""
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return build_definitions(client(monkeypatch, tmp_path, body), env)


def key(table: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", "gorgias", table])


def test_each_table_is_an_asset_and_the_lists_snapshots(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = definitions(monkeypatch, tmp_path)
    graph = loaded.resolve_asset_graph()

    assert set(graph.get_all_asset_keys()) == {
        key(name) for name in (*DATED, *SNAPSHOTS)
    }
    assert {name for name in DATED if graph.get(key(name)).is_partitioned} == set(DATED)
    assert not any(graph.get(key(name)).is_partitioned for name in SNAPSHOTS)
    job = loaded.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/exclusive-resource"] == "gorgias"
    assert job.tags.get("analytics/startable") == "true"
    assert not loaded.schedules


def test_a_run_of_one_day_loads_that_day(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    gorgias = FakeGorgias().install(throttled_adapter)
    job = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance,
            partition_key="2026-01-09",
            asset_selection=[key(name) for name in DATED],
        )

    assert result.success
    counts = {
        found.asset_key.path[-1]: found.metadata["dagster/row_count"].value
        for found in (
            event.materialization for event in result.get_asset_materialization_events()
        )
    }
    assert counts == {
        "tickets": 1,
        "messages": 0,
        "customers": 0,
        "events": 0,
        "satisfaction_surveys": 0,
    }
    [events] = gorgias.asked("events")
    assert (events["created_datetime[gte]"], events["created_datetime[lt]"]) == (
        "2026-01-09T00:00:00",
        "2026-01-10T00:00:00",
    )
    assert gorgias.asked("users") == []
    assert rows(tmp_path, "select id from raw_gorgias.tickets") == [(9,)]


def test_a_schedule_block_adds_a_daily_refresh(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    schedules = {
        schedule.name: schedule
        for schedule in definitions(monkeypatch, tmp_path, SCHEDULED).schedules or []
        if isinstance(schedule, dg.ScheduleDefinition)
    }

    assert list(schedules) == ["gorgias_refresh_schedule"]
    assert schedules["gorgias_refresh_schedule"].default_status == (
        dg.DefaultScheduleStatus.STOPPED
    )


def test_gorgias_needs_its_listing_and_its_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path)
    assert not build_definitions(listing(monkeypatch, tmp_path), env).jobs
    (tmp_path / "secrets/gorgias.json").unlink()
    with pytest.raises(ValueError, match="gorgias.json must be readable"):
        _ = build_definitions(client(monkeypatch, tmp_path, LISTED), env)
