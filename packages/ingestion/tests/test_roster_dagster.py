"""Roster in the reference Dagster consumer: one asset per table."""

from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import for_source
from tests.client_files import client, listing
from tests.conftest import ThrottledAdapter
from tests.roster_fakes import FakeRoster, environment, rows

JOB_NAME = "roster_load"
build_definitions = for_source("roster")

LISTED = """\
sources:
  roster:
    history_start: 2026-01-01
"""
SCHEDULED = LISTED + "    schedule: {refresh: daily}\n"
DATED = ("attributions", "referral_rewards", "clicks", "delete_events")


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str = LISTED
) -> dg.Definitions:
    """Roster's definitions, with the process environment a run reads."""
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return build_definitions(client(monkeypatch, tmp_path, body), env)


def key(table: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", "roster", table])


def test_each_table_is_an_asset_and_contacts_a_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = definitions(monkeypatch, tmp_path)
    graph = loaded.resolve_asset_graph()

    assert set(graph.get_all_asset_keys()) == {
        key(name) for name in (*DATED, "contacts")
    }
    assert {name for name in DATED if graph.get(key(name)).is_partitioned} == set(DATED)
    assert not graph.get(key("contacts")).is_partitioned
    job = loaded.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/exclusive-resource"] == "roster"
    assert job.tags["dagster/max_runtime"] == "7200"
    assert job.tags.get("analytics/startable") == "true"
    assert not loaded.schedules


def test_a_run_of_one_day_loads_that_day(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)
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
    # Roster's bounds are inclusive, so reward 10, stamped at the day's end,
    # is read too; merge keeps one copy when its own day is read.
    assert counts == {
        "attributions": 0,
        "referral_rewards": 2,
        "clicks": 0,
        "delete_events": 0,
    }
    [first, *_] = roster.asked("/v2/referral-rewards")
    assert (first["updatedAtMin"], first["updatedAtMax"]) == (
        "2026-01-09T00:00:00.000Z",
        "2026-01-10T00:00:00.000Z",
    )
    assert roster.asked("/v2/contacts") == []
    assert rows(
        tmp_path,
        "select referral_reward_id from raw_roster.referral_rewards order by 1",
    ) == [(9,), (10,)]


def test_a_schedule_block_adds_a_daily_refresh(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    schedules = {
        schedule.name: schedule
        for schedule in definitions(monkeypatch, tmp_path, SCHEDULED).schedules or []
        if isinstance(schedule, dg.ScheduleDefinition)
    }

    assert list(schedules) == ["roster_refresh_schedule"]
    assert schedules["roster_refresh_schedule"].default_status == (
        dg.DefaultScheduleStatus.STOPPED
    )


def test_roster_needs_its_listing_and_its_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path)
    assert not build_definitions(listing(monkeypatch, tmp_path), env).jobs
    (tmp_path / "secrets/roster.json").unlink()
    with pytest.raises(ValueError, match="roster.json must be readable"):
        _ = build_definitions(client(monkeypatch, tmp_path, LISTED), env)
